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

import fcntl
import hashlib
import json
import os
import secrets
import stat
import sys
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, call as mock_call

import pytest

from recovery.evidence import VerificationError, canonical_json_sha256
from recovery.lifecycle import advance


def rewrap_plan(table, secret, scope, key):
    active = table.key_dependencies(operator_secret=secret, include_descriptors=True)
    files = table.file_inventory(operator_secret=secret)["file_generations"]
    (version,) = [row["version"] for row in files if row["role"] == "active"]
    pair = active["key_dependencies"]
    return dict(
        operation="rewrap",
        table="docs",
        scope=scope,
        key_id=key,
        expected_file_id=active["file_id"],
        version=version,
        file_envelope_sha256=pair["file_envelope_sha256"],
        field_envelope_sha256=pair["field_envelope_sha256"],
    )


@pytest.fixture
def rewrap_table():
    from recovery.key_dependency import MANAGED_CIPHERS, primary_identity

    table = Mock()
    active = dict(
        file_id="ab" * 16,
        policy_id="cd" * 16,
        file_wrapping_key_id="old",
        field_wrapping_key_id="old",
        **dict.fromkeys(MANAGED_CIPHERS, "aes256-gcm"),
    )
    pair = active["key_dependencies"] = dict(
        kind="document",
        primary_binding="12" * 32,
        file_envelope_sha256="34" * 32,
        field_envelope_sha256="56" * 32,
    )
    for role in ("file", "field"):
        domain, _, member = primary_identity(
            dict(pair, file_id=active["file_id"]), "primary_" + role
        )
        pair[role] = dict(
            version=1,
            revision=2 if role == "file" else 1,
            role=role,
            scope=domain,
            member=member,
            key_reference="old",
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        )
    table.key_dependencies.return_value = active
    table.policy.return_value = dict(policy=dict(table_id=2))
    table.file_inventory.return_value = dict(
        table_id=2,
        file_generations=[dict(role="active", presence="file", version=None)],
    )
    return table


@pytest.mark.parametrize("scope", ["file", "field"])
@pytest.mark.parametrize("digest", ["00" * 32, hashlib.sha256(b"").hexdigest()])
def test_rewrap_rejects_empty_envelopes_before_approval(
    tmp_path, rewrap_table, scope, digest
):
    plan = rewrap_plan(rewrap_table, secrets.token_bytes(32), "file", "new")
    plan[scope + "_envelope_sha256"] = digest
    with pytest.raises(ValueError, match="invalid rewrap plan"):
        advance(None, plan, tmp_path / "state", operator_secret=None, dry_run=True)


@pytest.mark.parametrize("scope", ["file", "field"])
@pytest.mark.parametrize("change", ["file", "field", "version", "target"])
def test_rewrap_rejects_stale_pair_before_intent(tmp_path, rewrap_table, scope, change):
    db = Mock()
    db.protected_table.return_value = table = rewrap_table
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    plan = rewrap_plan(table, secret, scope, "new")
    if change == "version":
        plan["version"] = "ff" * 16
    elif change == "target":
        plan["key_id"] = "old"
    else:
        plan[change + "_envelope_sha256"] = "ff" * 32
    with pytest.raises(ValueError, match="rewrap"):
        advance(db, plan, path, operator_secret=secret)
    table.rewrap_key.assert_not_called()
    assert not path.exists()


@pytest.mark.parametrize("present", [False, True])
def test_rewrap_cancel_retry_binds_exact_native_copy(tmp_path, rewrap_table, present):
    db = Mock()
    db.protected_table.return_value = table = rewrap_table
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    plan = rewrap_plan(table, secret, "file", "new")
    policy = table.policy.return_value
    files = table.file_inventory.return_value["file_generations"]

    def step(cancel):
        return advance(db, plan, path, operator_secret=secret, cancel=cancel)

    table.rewrap_key.side_effect = OSError("interrupted")
    with pytest.raises(OSError, match="interrupted"):
        step(False)
    files.append(
        dict(
            role="pending", version="ee" * 16, presence="file" if present else "missing"
        )
    )
    job = policy["file_rewrap"] = dict(
        operation_id=bytes.fromhex(table.rewrap_key.call_args.kwargs["operation_id"]),
        source_version=None,
        file_id=[171] * 16,
        published=False,
        successor=dict(version=[238] * 16, wrapping_key_id="new"),
    )
    with pytest.raises(OSError, match="interrupted"):
        step(True)
    intent = path.read_bytes()
    table.rewrap_key.reset_mock()

    files[1]["presence"] = "missing" if present else "file"
    with pytest.raises(ValueError, match="rewrap candidate changed"):
        step(True)
    files[1]["presence"] = "file" if present else "missing"

    # Same source, key pair and target key, different reserved destination.
    job["successor"]["version"] = [239] * 16
    files[1]["version"] = "ef" * 16
    with pytest.raises(ValueError, match="rewrap candidate changed"):
        step(True)
    table.rewrap_key.assert_not_called()
    assert path.read_bytes() == intent

    del policy["file_rewrap"]
    files.pop()
    if present:
        with pytest.raises(ValueError, match="rewrap cancellation record"):
            step(True)
        assert path.read_bytes() == intent
    else:
        # No physical copy had been installed, so native cancellation
        # releases the reservation without creating a retained generation.
        assert step(True)["phase"] == "cancelled"
        assert step(False)["phase"] == "cancelled"
    table.rewrap_key.assert_not_called()


def _native_directory_options(tmp_path, monkeypatch, relational):
    monkeypatch.syspath_prepend(
        Path(__file__).resolve().parents[1] / "py/packages/embedded/tests"
    )
    from test_protected_tables import _column_schemas

    root = tmp_path / "db"
    secret = secrets.token_bytes(32)
    options = dict(database="main", issuer="hospital", auth_revision=7, catalog_epoch=4)
    for scope in ("file_keyring", "field_keyring"):
        path = tmp_path / scope
        path.touch(mode=0o600)
        keys = [dict(id=k, key=secrets.token_hex(32)) for k in ("old", "new")]
        path.write_text(json.dumps(dict(active="old", keys=keys)))
        options[scope] = str(path)
    schema = (
        _column_schemas()[2]
        if relational
        else dict(
            storage_mode="protected_document",
            managed_encryption=dict(
                field="notes",
                read_role="reader",
                write_role="writer",
                decrypt_role="decryptor",
            ),
        )
    )
    return root, options, secret, schema


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
@pytest.mark.parametrize("relational", [False, True], ids=("document", "column"))
@pytest.mark.parametrize("change", ["retained_file", "catalog"])
def test_native_inventory_reopens_all_generations_after_a_changed_scan(
    tmp_path, monkeypatch, relational, change
):
    from contextlib import contextmanager
    from shutil import copyfile

    from recovery import lifecycle, managed

    root, options, secret, schema = _native_directory_options(
        tmp_path, monkeypatch, relational
    )
    with lifecycle.open_offline(root, {}, options, secret, lambda: None) as db:
        db.create_table("docs", schema)
        plan = rewrap_plan(db.protected_table("docs"), secret, "file", "new")
    with lifecycle.open_offline(root, {}, options, secret, lambda: None) as db:
        applied = advance(db, plan, tmp_path / "rewrap", operator_secret=secret)
    assert applied["phase"] == "complete"
    first = managed.inspect(root, options, secret)
    table = first["tables"]["docs"]
    prior = root / "embedded/tables" / f"{table['table_id']}.aflite"
    assert prior.is_file()
    before = prior.stat()
    offline = lifecycle.open_offline

    @contextmanager
    def replace_retained_file(*args, **kwargs):
        with offline(*args, **kwargs) as handle:
            yield handle
        # After the SDK has authenticated and closed the predecessor,
        # replace it with identical encrypted bytes on another inode.
        copyfile(prior, tmp_path / "copy").replace(prior)

    list_tables = type(db).list_tables

    def publish_another_table(handle):
        names = list_tables(handle)
        if "late" not in names:
            handle.create_table("late", schema)
        return names

    with monkeypatch.context() as patch:
        if change == "retained_file":
            patch.setattr(lifecycle, "open_offline", replace_retained_file)
            reason = "managed generation changed during inspection"
        else:
            patch.setattr(type(db), "list_tables", publish_another_table)
            reason = "managed table inventory changed during inspection"
        with pytest.raises(ValueError, match=reason):
            managed.inspect(root, options, secret)

    fresh = managed.inspect(root, options, secret)
    assert fresh["generation"] != first["generation"]
    assert set(fresh["tables"]) == (
        {"docs", "late"} if change == "catalog" else {"docs"}
    )
    if change == "retained_file":
        assert not os.path.samestat(before, prior.stat())
    row = fresh["tables"]["docs"]
    (retained,) = row["retired"]
    assert retained["role"] == "retired" and retained["presence"] == "file"
    assert retained["envelope_sha256"] == plan["file_envelope_sha256"]
    assert retained["key_dependencies"]["file"]["key_reference"] == "old"
    assert row["active"]["key_dependencies"]["file"]["key_reference"] == "new"
    assert row["active"]["file_id"] == retained["file_id"] == plan["expected_file_id"]
    assert len(list(prior.parent.glob("*.aflite"))) == len(fresh["tables"]) + 1


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
@pytest.mark.parametrize("relational", [False, True], ids=("document", "column"))
def test_offline_rewrap_pins_a_cold_file_through_close(
    tmp_path, monkeypatch, relational
):
    from recovery import lifecycle
    from recovery.evidence import file_generation

    root, options, secret, schema = _native_directory_options(
        tmp_path, monkeypatch, relational
    )
    with lifecycle.open_offline(root, {}, options, secret, lambda: None) as db:
        db.create_table("docs", schema)
        table = db.protected_table("docs")
        original = rewrap_plan(table, secret, "field", "new")
        # An offline read must release the first writer and still allow a
        # later, authorized native mutation to acquire a new writer.
        assert table.rewrap_key("field", "new", operator_secret=secret)
        after = rewrap_plan(table, secret, "field", "new")
        assert original["file_envelope_sha256"] == after["file_envelope_sha256"]
        assert original["field_envelope_sha256"] != after["field_envelope_sha256"]
        (file,) = (root / "embedded/tables").glob("*.aflite")
        cut = file_generation(file.stat())
        assert rewrap_plan(table, secret, "field", "new") == after
        assert file_generation(file.stat()) == cut
    assert file_generation(file.stat()) == cut
    assert "offline_key_inventory" not in options
    with lifecycle.open_offline(root, {}, options, secret, lambda: None) as db:
        assert rewrap_plan(db.protected_table("docs"), secret, "field", "new") == after
    assert file_generation(file.stat()) == cut

    # Reopen at every boundary. Reclaiming the old file must leave the
    # authenticated rewrap receipt usable on both document and column stores.
    def step(plan, **flags):
        with lifecycle.open_offline(root, {}, options, secret, lambda: None) as db:
            return advance(
                db, plan, tmp_path / plan["operation"], operator_secret=secret, **flags
            )

    rewrap = dict(after, scope="file")
    complete = step(rewrap)
    assert complete["phase"] == "complete"
    retire = dict(
        operation="retire",
        table=rewrap["table"],
        version=rewrap["version"],
        expected_file_id=rewrap["expected_file_id"],
        envelope_sha256=rewrap["file_envelope_sha256"],
    )
    assert step(retire)["phase"] == "verified"
    assert step(retire, reclaim=True)["phase"] == "complete"
    assert not file.exists()
    assert step(rewrap) == complete
    assert not file.exists()


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
@pytest.mark.parametrize(
    "renamed,cutover",
    [(False, False), (True, False), (True, True)],
    ids=["before-rename", "after-rename", "publication-busy"],
)
def test_native_rewrap_cancellation_across_rename(
    tmp_path, monkeypatch, renamed, cutover
):
    from contextlib import contextmanager

    import antfly_embedded as af
    from antfly_embedded._protected import ProtectedTable
    from antfly_embedded.errors import AntflyError, BusyError

    secret = secrets.token_bytes(32)
    root = tmp_path / "db"
    checkpoint = tmp_path / "progress"
    tables = root / "embedded/tables"
    options = dict(database="main", issuer="hospital", auth_revision=7, catalog_epoch=4)
    for scope in ("file_keyring", "field_keyring"):
        path = tmp_path / scope
        with path.open("x") as stream:
            os.fchmod(stream.fileno(), 0o600)
            keys = [dict(id=k, key=secrets.token_hex(32)) for k in ("old", "new")]
            json.dump(dict(active="old", keys=keys), stream)
        options[scope] = str(path)

    @contextmanager
    def opened():
        with af.open(root, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            yield db

    native = ProtectedTable.rewrap_key

    def step(db, cancel=False):
        return advance(db, plan, checkpoint, operator_secret=secret, cancel=cancel)

    def interrupt(table, *args, **kwargs):
        # Only interrupt the native call after the source is open. The
        # catalog can reserve the successor, but the writer cannot stage it.
        held = tmp_path / "held"
        tables.rename(held)
        try:
            tables.touch()
            return native(table, *args, **kwargs)
        finally:
            tables.unlink(missing_ok=True)
            held.rename(tables)

    with opened() as db:
        db.create_table(
            "docs",
            dict(
                storage_mode="protected_document",
                managed_encryption=dict(
                    field="notes",
                    read_role="reader",
                    write_role="writer",
                    decrypt_role="decryptor",
                ),
            ),
        )
        plan = rewrap_plan(db.protected_table("docs"), secret, "file", "new")

        with monkeypatch.context() as patch:
            patch.setattr(ProtectedTable, "rewrap_key", interrupt)
            with pytest.raises(AntflyError):
                step(db)
    assert json.loads(checkpoint.read_bytes())["phase"] == "planned"

    with opened() as db:
        table = db.protected_table("docs")
        inventory = table.file_inventory(operator_secret=secret)
        active, pending = inventory["file_generations"]
        assert active["role"] == "active"
        assert pending["role"] == "pending" and pending["presence"] == "missing"
        version = pending["version"]
        candidate = tables / f"{inventory['table_id']}-{version}.aflite"
        if renamed and not cutover:
            # Lose the native cold seal before the journal can authorize
            # publication. The named, installed file is still cancellable.
            def lose_seal(table, *args, **kwargs):
                assert kwargs["stage_only"]
                assert native(table, *args, **kwargs) is True
                raise OSError("lost staged file reply")

            with monkeypatch.context() as fault:
                fault.setattr(ProtectedTable, "rewrap_key", lose_seal)
                with pytest.raises(OSError, match="lost staged file reply"):
                    step(db)
            assert json.loads(checkpoint.read_bytes())["phase"] == "planned"
        if cutover:
            # Staging uses a cold reader. Only publication requires the
            # writer lock, by which point the seal is already durable.
            lock = Path(str(candidate) + ".aflite-lock")
            lock.mkdir()
            try:
                with pytest.raises(BusyError):
                    step(db)
            finally:
                lock.rmdir()
    assert candidate.is_file() == renamed

    if cutover:
        staged = json.loads(checkpoint.read_bytes())
        assert staged["phase"] == "staged" and staged["successor"]["version"] == version

        def finish(table, *args, **kwargs):
            assert not kwargs["stage_only"]
            assert kwargs["verified_successor"] == staged["successor"]
            return native(table, *args, **kwargs)

        with opened() as db, monkeypatch.context() as patch:
            patch.setattr(ProtectedTable, "rewrap_key", finish)
            with pytest.raises(ValueError, match="cannot cancel a verified cutover"):
                step(db, cancel=True)
            assert step(db)["phase"] == "complete"
        return

    def lose_reply(table, *args, **kwargs):
        assert kwargs["cancel"]
        changed = native(table, *args, **kwargs)
        assert changed is True
        raise OSError("lost native cancellation reply")

    with opened() as db, monkeypatch.context() as patch:
        table = db.protected_table("docs")
        job = table.policy()["file_rewrap"]
        assert not job["published"] and (not renamed or job["source_fenced"])
        patch.setattr(ProtectedTable, "rewrap_key", lose_reply)
        with pytest.raises(OSError, match="lost native cancellation reply"):
            step(db, cancel=True)
    intent = json.loads(checkpoint.read_bytes())
    assert intent["phase"] == "cancelling" and intent["rewrap_version"] == version
    assert intent["rewrap_presence"] == ("file" if renamed else "missing")

    monkeypatch.setattr(
        ProtectedTable,
        "rewrap_key",
        Mock(side_effect=AssertionError("replayed cancellation")),
    )
    with opened() as db:
        done = step(db, cancel=True)
        assert done["phase"] == "cancelled"
        table = db.protected_table("docs")
        assert rewrap_plan(table, secret, "file", "new") == plan
        if renamed:
            keys = table.retired_key_dependencies(version, operator_secret=secret)
            assert keys["file_id"] == plan["expected_file_id"]
            assert keys["file_wrapping_key_id"] == "new"
            removed = table.reclaim_retired_file(version, operator_secret=secret)
            assert removed is True
    assert not candidate.exists()
    with opened() as db:
        assert step(db) == done
        # A fresh publication must be able to install its own source fence.
        changed = native(
            db.protected_table("docs"), "file", "new", operator_secret=secret
        )
        assert changed is True
    with opened() as db:
        keys = db.protected_table("docs").key_dependencies(operator_secret=secret)
        assert keys["file_id"] == plan["expected_file_id"]
        assert keys["file_wrapping_key_id"] == "new"


def cancel_installed_rewrap(policy, files):
    owner = policy.pop("file_rewrap")["operation_id"]
    files[1]["role"] = "cancelled"
    policy["retired_generations"] = dict(
        files=[
            dict(
                version=[238] * 16,
                rewrap_operation_id=owner,
                cancelled_rewrap=True,
                keys=dict(
                    file_id=[171] * 16,
                    file_wrapping_key_id="new",
                    field_wrapping_key_id="old",
                ),
            )
        ]
    )


def test_file_rewrap_cancellation_after_interruption(tmp_path, rewrap_table):
    db = Mock()
    db.protected_table.return_value = table = rewrap_table
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    plan = rewrap_plan(table, secret, "file", "new")
    policy = table.policy.return_value
    files = table.file_inventory.return_value["file_generations"]

    def step(**kwargs):
        return advance(db, plan, path, operator_secret=secret, **kwargs)

    table.rewrap_key.side_effect = OSError("interrupted")
    with pytest.raises(OSError, match="interrupted"):
        step()
    assert json.loads(path.read_bytes())["phase"] == "planned"
    # The native publisher fenced its source before the interruption.
    files.append(dict(role="pending", version="ee" * 16, presence="file"))
    policy["file_rewrap"] = dict(
        operation_id=bytes.fromhex(table.rewrap_key.call_args.kwargs["operation_id"]),
        source_version=None,
        file_id=[171] * 16,
        published=False,
        successor=dict(version=[238] * 16, wrapping_key_id="different"),
    )
    with pytest.raises(ValueError, match="different file rewrap"):
        step(cancel=True)
    table.rewrap_key.assert_called_once()
    policy["file_rewrap"]["successor"]["wrapping_key_id"] = "new"

    def cancel(scope, key, **kwargs):
        assert scope == "file" and key == "new" and kwargs["cancel"]
        assert json.loads(path.read_bytes())["phase"] == "cancelling"
        cancel_installed_rewrap(policy, files)
        raise OSError("lost cancellation reply")

    table.rewrap_key.side_effect = cancel
    with pytest.raises(OSError, match="lost cancellation reply"):
        step(cancel=True)
    with pytest.raises(ValueError, match="explicit cancellation"):
        step()
    pin = Mock()
    assert step(cancel=True, pin_active=pin)["phase"] == "cancelled"
    assert pin.call_args_list == [mock_call(2, None)] * 2
    assert step()["phase"] == "cancelled"
    assert table.rewrap_key.call_count == 2
    assert files[1]["presence"] == "file"
    policy["retired_generations"]["files"][0]["keys"]["file_wrapping_key_id"] = "other"
    with pytest.raises(ValueError, match="rewrap cancellation record"):
        step()
    assert table.rewrap_key.call_count == 2


def stage_rewrap(table, kwargs):
    assert kwargs["stage_only"] and kwargs["max_file_bytes"] > 0
    files = table.file_inventory.return_value["file_generations"]
    version = files[0]["version"]
    files.append(dict(role="pending", version="ee" * 16, presence="file"))
    table.policy.return_value["file_rewrap"] = dict(
        operation_id=bytes.fromhex(kwargs["operation_id"]),
        source_version=None if version is None else bytes.fromhex(version),
        file_id=[171] * 16,
        published=False,
        source_fenced=True,
        verified_envelope_sha256=[170] * 32,
        successor=dict(version=[238] * 16, wrapping_key_id="new"),
    )
    return True


def publish_rewrap(table, kwargs, *, retain_fence=False):
    assert not kwargs["stage_only"]
    assert kwargs["verified_successor"] == dict(
        version="ee" * 16, file_envelope_sha256="aa" * 32
    )
    owner = bytes.fromhex(kwargs["operation_id"])
    job = table.policy.return_value["file_rewrap"]
    assert bytes(job["operation_id"]) == owner
    if retain_fence:
        job["published"] = True
    else:
        del table.policy.return_value["file_rewrap"]
    active = table.key_dependencies.return_value
    active["file_wrapping_key_id"] = "new"
    pair = active["key_dependencies"]
    pair["file"]["key_reference"] = "new"
    pair["file_envelope_sha256"] = "aa" * 32
    policy = table.policy.return_value
    source = dict(file_id=[171] * 16, file_envelope_sha256=[52] * 32)
    files = table.file_inventory.return_value["file_generations"]
    version = files[0]["version"]
    policy["retired_generations"] = dict(
        files=[
            dict(
                version=None if version is None else bytes.fromhex(version),
                keys=source,
                rewrap_operation_id=owner,
            )
        ]
    )
    files[0]["role"] = "retired"
    files[1]["role"] = "active"
    return source


@pytest.mark.parametrize(
    "change", ["digest", "missing", "fence", "late_fence", "unchanged"]
)
def test_rewrap_resume_checks_signed_predecessor_before_finishing_fence(
    tmp_path, rewrap_table, change
):
    db = Mock()
    db.protected_table.return_value = table = rewrap_table
    secret = secrets.token_bytes(32)
    plan = rewrap_plan(table, secret, "file", "new")
    path = tmp_path / "checkpoint"

    def step(**kwargs):
        return advance(db, plan, path, operator_secret=secret, **kwargs)

    def publish(*args, **kwargs):
        if kwargs["stage_only"]:
            return stage_rewrap(table, kwargs)
        publish_rewrap(table, kwargs, retain_fence=True)
        raise OSError("lost publication")

    table.rewrap_key.side_effect = publish
    with pytest.raises(OSError, match="lost publication"):
        step()
    policy = table.policy.return_value
    files = table.file_inventory.return_value["file_generations"]
    source = policy["retired_generations"]["files"][0]["keys"]
    if change == "digest":
        source["file_envelope_sha256"] = [1] * 32
    elif change == "missing":
        files[0]["presence"] = "missing"
    elif change == "fence":
        policy["file_rewrap"]["successor"]["version"] = [1] * 16
    elif change == "late_fence":
        # Another resume finished the published job during inspection.
        # The old receipt must not authorize a second writer call.
        table.policy.side_effect = [policy, dict(policy, file_rewrap=None)]
    if change != "unchanged":
        expected = "managed policy changed" if change == "late_fence" else "rewrap"
        with pytest.raises(ValueError, match=expected):
            step()
        assert table.rewrap_key.call_count == 2
        assert json.loads(path.read_bytes())["phase"] == "staged"
        return
    with pytest.raises(ValueError, match="cannot cancel a verified cutover"):
        step(cancel=True)

    def finish(scope, key, **kwargs):
        assert scope == "file" and key == "new" and not kwargs["stage_only"]
        del policy["file_rewrap"]
        return True

    table.rewrap_key.side_effect = finish
    pin = Mock()
    assert step(pin_active=pin)["phase"] == "complete"
    assert pin.call_args_list == [mock_call(2, "ee" * 16)] * 2
    assert step()["phase"] == "complete"
    assert table.rewrap_key.call_count == 3
    complete = path.read_bytes()
    for preview in (True, False):
        with pytest.raises(ValueError, match="cannot cancel published member"):
            step(cancel=True, dry_run=preview)
    assert table.rewrap_key.call_count == 3
    assert path.read_bytes() == complete


@pytest.mark.parametrize("version", [None, "cc" * 16])
def test_file_rewrap_retry_after_reclaim_requires_completed_receipt(
    tmp_path, rewrap_table, version
):
    db = Mock()
    db.protected_table.return_value = table = rewrap_table
    secret = secrets.token_bytes(32)
    path = tmp_path / "checkpoint"
    source = table.file_inventory.return_value["file_generations"][0]
    source["version"] = version
    plan = rewrap_plan(table, secret, "file", "new")

    def step(**options):
        return advance(db, plan, path, operator_secret=secret, **options)

    def publish(*args, **kwargs):
        if kwargs["stage_only"]:
            return stage_rewrap(table, kwargs)
        publish_rewrap(table, kwargs)
        raise OSError("lost publication reply")

    table.rewrap_key.side_effect = publish
    with pytest.raises(OSError, match="lost publication reply"):
        step()
    # Even with no pending writer fence, publication still needs the
    # original source until the receipt itself is durable.
    intent = path.read_bytes()
    source["presence"] = "missing"
    with pytest.raises(ValueError, match="rewrap predecessor"):
        step()
    assert path.read_bytes() == intent
    source["presence"] = "file"
    complete = step()
    assert complete["phase"] == "complete"
    receipt = path.read_bytes()
    assert complete["successor"] == dict(
        version="ee" * 16, file_envelope_sha256="aa" * 32
    )
    installed = table.file_inventory.return_value["file_generations"][1]
    installed["version"] = "ff" * 16
    with pytest.raises(ValueError, match="verified rewrap successor"):
        step()
    assert path.read_bytes() == receipt
    installed["version"] = complete["successor"]["version"]

    # A separate retirement can then remove the file. The signed
    # history and exact predecessor identity must still be available.
    source["presence"] = "missing"
    pin = Mock()
    assert step(pin_predecessor=pin) == complete
    pin.assert_called_once_with(2, version, "missing")
    history = table.policy.return_value["retired_generations"]["files"]
    history[0]["keys"]["file_envelope_sha256"] = [12] * 32
    with pytest.raises(ValueError, match="rewrap predecessor"):
        step()
    history.clear()
    with pytest.raises(ValueError, match="rewrap predecessor"):
        step()
    assert path.read_bytes() == receipt
    assert table.rewrap_key.call_count == 2


@pytest.fixture
def inspected_table(rewrap_table):
    active = rewrap_table.key_dependencies.return_value
    retired = deepcopy(active)
    retired["file_wrapping_key_id"] = "previous"
    pair = retired["key_dependencies"]
    pair["file"]["key_reference"] = "previous"
    pair["file_envelope_sha256"] = "76" * 32
    rewrap_table.retired_key_dependencies.return_value = retired
    rewrap_table.policy.return_value["retired_generations"] = dict(
        files=[
            dict(
                version=None,
                keys=dict(
                    file_id=bytes.fromhex(active["file_id"]),
                    file_cipher="aes256_gcm",
                    file_envelope_sha256=bytes.fromhex("76" * 32),
                    file_wrapping_key_id="previous",
                    field_wrapping_key_id="old",
                ),
            )
        ]
    )
    files = rewrap_table.file_inventory.return_value["file_generations"]
    files[0]["version"] = "bb" * 16
    files.append(dict(role="retired", presence="file", version=None))
    return rewrap_table


@pytest.mark.parametrize("role", ["active", "retired"])
def test_fleet_inspection_rejects_unaccounted_key_claims(inspected_table, role):
    from recovery import managed

    active = inspected_table.key_dependencies.return_value
    retired = inspected_table.retired_key_dependencies.return_value
    secret = secrets.token_bytes(32)
    observed = managed._collect("docs", inspected_table, secret, {})
    assert observed["retired"][0]["key_dependencies"] == retired["key_dependencies"]
    inspected_table.retired_key_dependencies.assert_called_once_with(
        None, operator_secret=secret
    )
    (active if role == "active" else retired)["wrapping_key_id"] = "unaccounted"
    with pytest.raises(ValueError, match="unexpected key claim"):
        managed._collect("docs", inspected_table, secret, {})


@pytest.mark.parametrize(
    ("deadline", "parent"), [(102, None), (None, 102), (103, 102), (102, 103)]
)
def test_fleet_inspection_shares_remaining_time_across_retained_and_cancelled_files(
    inspected_table, lifecycle_clock, deadline, parent
):
    from recovery import managed, operation_control

    table = inspected_table
    secret = secrets.token_bytes(32)
    previous = table.policy.return_value["retired_generations"]["files"]
    version = "ee" * 16
    previous.append(
        dict(previous[0], version=bytes.fromhex(version), cancelled_rewrap=True)
    )
    table.file_inventory.return_value["file_generations"].append(
        dict(role="cancelled", presence="file", version=version)
    )

    def inventory(**kwargs):
        lifecycle_clock.return_value += 0.125
        return table.file_inventory.return_value

    def retained(*args, **kwargs):
        lifecycle_clock.return_value += 0.375
        return table.retired_key_dependencies.return_value

    table.file_inventory.side_effect = inventory
    table.retired_key_dependencies.side_effect = retained
    limits = dict(max_rows=8, max_bytes=1 << 20, memory_bytes=4 << 20, concurrency=1)
    with operation_control.admitted(parent, limits) if parent else nullcontext():
        observed = managed._collect("docs", table, secret, {}, deadline)
    assert [row["role"] for row in observed["retired"]] == ["retired", "cancelled"]
    assert table.retired_key_dependencies.call_args_list == [
        mock_call(None, operator_secret=secret, timeout_ms=1875),
        mock_call(version, operator_secret=secret, timeout_ms=1500),
    ]


@pytest.mark.parametrize("expired_read", range(1, 8))
def test_fleet_inspection_expiry_stops_at_the_last_admitted_read(
    inspected_table, lifecycle_clock, expired_read
):
    from recovery import managed

    reads = []

    def observe(name):
        reads.append(name)
        if len(reads) == expired_read:
            lifecycle_clock.return_value = 101.0
        return getattr(inspected_table, name).return_value

    inventory = ["key_dependencies", "policy", "file_inventory"]
    sequence = [*inventory, "retired_key_dependencies", *inventory]
    for name in set(sequence):
        getattr(inspected_table, name).side_effect = lambda *args, name=name, **kwargs: (
            observe(name)
        )
    with pytest.raises(VerificationError, match="deadline exceeded"):
        managed._collect("docs", inspected_table, secrets.token_bytes(32), {}, 101)
    assert reads == sequence[:expired_read]


@pytest.mark.parametrize("cut", [1, 2])
def test_fleet_inspection_checks_deadline_between_reservation_and_table_listing(
    tmp_path, monkeypatch, lifecycle_clock, rewrap_table, cut
):
    from recovery import managed

    tables = tmp_path / "embedded/tables"
    tables.mkdir(parents=True)
    (tables / "2.aflite").touch()
    af, db = Mock(), Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    db.protected_table.return_value = rewrap_table
    db.list_tables.return_value = ["docs"]

    def reservations(**kwargs):
        if db.pending_plaintext_migrations.call_count == cut:
            lifecycle_clock.return_value = 101.0
        return []

    db.pending_plaintext_migrations.side_effect = reservations
    with pytest.raises(VerificationError, match="deadline exceeded"):
        managed.inspect(tmp_path, {}, secrets.token_bytes(32), deadline=101)
    assert db.list_tables.call_count == cut - 1


def test_published_rewrap_fence_blocks_fleet_inventory(rewrap_table):
    from recovery import managed

    rewrap_table.policy.return_value["file_rewrap"] = dict(published=True)
    with pytest.raises(ValueError, match="unfinished file rewrap"):
        managed._collect("docs", rewrap_table, secrets.token_bytes(32), {})


def test_fleet_inventory_rejects_late_rewrap_fence(rewrap_table):
    from recovery import managed

    policy = rewrap_table.policy.return_value
    rewrap_table.policy.side_effect = [
        policy,
        dict(policy, file_rewrap=dict(published=True)),
    ]
    with pytest.raises(ValueError, match="managed policy changed"):
        managed._collect("docs", rewrap_table, secrets.token_bytes(32), {})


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


def rotation_job(plan, version="ab" * 16, *, rows=None):
    return dict(
        operation_id=list(bytes.fromhex(plan["operation_id"])),
        source_file_id=list(bytes.fromhex(plan["expected_file_id"])),
        file_key_id=plan["file_key_id"],
        field_key_id=plan["field_key_id"],
        successor=dict(file_id=list(bytes.fromhex(version))),
        source_fenced=True,
        rows_copied=rows,
    )


def pending_rotation(table, directory=None):
    table.policy.return_value = dict(
        policy=dict(table_id=4), field_rekey=rotation_job(rotation())
    )
    if directory is not None:
        (directory / "embedded/tables" / f"4-{'ab' * 16}.aflite").write_bytes(
            b"pending"
        )
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version=None, presence="file"),
            dict(role="pending", version="ab" * 16, presence="file"),
        ]
    )


def rotation_source(plan, version=None):
    return dict(
        version=bytes.fromhex(version) if version is not None else None,
        keys=dict(
            file_id=bytes.fromhex(plan["expected_file_id"]),
            file_envelope_sha256=[238] * 32,
        ),
    )


@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize(
    "fault",
    [
        "version",
        "role",
        "active",
        "duplicate",
        "job",
        "successor",
        "fence",
        "source",
        "key",
        "rows",
    ],
)
def test_rotation_resume_binds_native_reservation_before_mutation(
    tmp_path, cancel, fault
):
    db = Mock()
    table = db.protected_table.return_value
    plan = rotation()
    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    pending_rotation(table)
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
    table.rekey_field.return_value = dict(
        rows_copied=2, complete=False, cancelled=False, file_id=plan["expected_file_id"]
    )
    progress = advance(db, plan, path, operator_secret=secret)
    assert progress["file_id"] == "ab" * 16
    before = path.read_bytes()
    files = table.file_inventory.return_value["file_generations"]
    job = table.policy.return_value["field_rekey"]
    other = [0xCD] * 16
    if fault == "version":
        files[1]["version"] = "cd" * 16
    elif fault == "role":
        files[1]["role"] = "retired"
    elif fault == "active":
        files[1]["role"] = "active"
        job["rows_copied"] = 1
    elif fault == "duplicate":
        files.append(dict(files[1]))
    elif fault == "job":
        job["operation_id"] = other
    elif fault == "successor":
        job["successor"]["file_id"] = other
    elif fault == "fence":
        job["source_fenced"] = False
    elif fault == "source":
        job["source_file_id"] = other
    elif fault == "key":
        job["field_key_id"] = "other"
    else:
        job["rows_copied"] = 2
    with pytest.raises(
        ValueError, match="rotation (successor|reservation|publication)"
    ):
        advance(db, plan, path, operator_secret=secret, cancel=cancel)
    table.rekey_field.assert_called_once()
    assert path.read_bytes() == before


@pytest.mark.parametrize("first_page", [True, False])
def test_rotation_lost_cutover_reply_does_not_dispatch_again(tmp_path, first_page):
    db = Mock()
    table = db.protected_table.return_value
    plan = rotation()
    path = tmp_path / "copy"
    secret = secrets.token_bytes(32)
    pending_rotation(table)
    if not first_page:
        table.rekey_field.return_value = dict(
            rows_copied=2,
            complete=False,
            cancelled=False,
            file_id=plan["expected_file_id"],
        )
        assert advance(db, plan, path, operator_secret=secret)["phase"] == "copying"

    def cutover(**kwargs):
        successor = "ab" * 16
        rows = 0 if first_page else 3
        if kwargs["stage_only"]:
            assert kwargs["after_rows"] == (0 if first_page else 2)
            return dict(
                file_id=plan["expected_file_id"],
                staged_file_id=successor,
                rows_copied=rows,
                complete=False,
                cancelled=False,
            )
        assert kwargs["verified_successor"] == dict(file_id=successor, rows_copied=rows)
        assert json.loads(path.read_bytes())["phase"] == "staged"
        table.policy.return_value.update(
            field_rekey=rotation_job(plan, successor, rows=rows),
            retired_generations=dict(files=[rotation_source(plan)]),
        )
        table.file_inventory.return_value = dict(
            file_generations=[
                dict(role="retired", version=None, presence="file"),
                dict(role="active", version=successor, presence="file"),
            ]
        )
        table.key_dependencies.return_value = dict(
            file_id=successor, file_wrapping_key_id="new", field_wrapping_key_id="new"
        )
        raise OSError("lost reply after cutover")

    table.rekey_field.side_effect = cutover
    with pytest.raises(OSError, match="lost reply"):
        advance(db, plan, path, operator_secret=secret)
    table.rekey_field.reset_mock()
    table.key_dependencies.return_value["file_wrapping_key_id"] = "wrong"
    with pytest.raises(ValueError, match="unexpected successor key"):
        advance(db, plan, path, operator_secret=secret)
    table.key_dependencies.return_value["file_wrapping_key_id"] = "new"
    # A committed native cutover is ahead of the staged checkpoint.
    # Recovery still needs its retained source before sealing completion.
    before = path.read_bytes()
    source = table.file_inventory.return_value["file_generations"][0]
    source["presence"] = "missing"
    with pytest.raises(ValueError, match="rotation predecessor"):
        advance(db, plan, path, operator_secret=secret)
    source["presence"] = "file"
    record = table.policy.return_value["retired_generations"]["files"][0]
    record["keys"]["file_id"] = bytes(16)
    with pytest.raises(ValueError, match="rotation predecessor"):
        advance(db, plan, path, operator_secret=secret)
    record["keys"]["file_id"] = bytes.fromhex(plan["expected_file_id"])
    assert path.read_bytes() == before
    result = advance(db, plan, path, operator_secret=secret)
    assert result["phase"] == "complete"
    assert result["rows"] == (0 if first_page else 3)
    assert result["file_id"] == "ab" * 16
    table.rekey_field.assert_not_called()


@pytest.mark.parametrize("fault", ["missing", "page", "close", "changed_close", "none"])
def test_offline_rotation_pins_only_the_pending_writer(tmp_path, monkeypatch, fault):
    from contextlib import contextmanager
    from recovery import lifecycle, managed

    root = tmp_path / "store"
    tables = root / "embedded/tables"
    tables.mkdir(parents=True)
    db, af = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    table = db.protected_table.return_value
    pending_rotation(table, root)
    candidate = tables / f"4-{'ab' * 16}.aflite"
    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    plan = rotation()

    def replace():
        replacement = tmp_path / "other"
        replacement.write_bytes(candidate.read_bytes())
        replacement.replace(candidate)

    @contextmanager
    def opened(*args, **kwargs):
        yield db
        if fault == "close" and table.rekey_field.call_count == 2:
            replace()
        if fault == "changed_close" and table.rekey_field.call_count == 2:
            candidate.write_bytes(b"changed after page")

    def page(**kwargs):
        rows = table.rekey_field.call_count * 2
        if fault == "page" and rows == 4:
            replace()
        else:
            candidate.write_bytes(str(rows).encode())
        return dict(
            rows_copied=rows,
            complete=False,
            cancelled=False,
            file_id=plan["expected_file_id"],
        )

    def step():
        pin = managed.StorePin(root, None)
        return lifecycle.advance_offline(
            root,
            {},
            {},
            plan,
            path,
            operator_secret=secret,
            store=pin.identity,
            store_pin=pin,
            check_current=pin.check,
        )

    af.open.side_effect = opened
    table.rekey_field.side_effect = page
    assert step()["rows"] == 2
    if fault == "missing":
        candidate.unlink()
    if fault == "none":
        assert step()["rows"] == 4
    else:
        with pytest.raises(ValueError, match="managed active generation changed"):
            step()
    expected = 4 if fault in ("close", "changed_close", "none") else 2
    assert json.loads(path.read_bytes())["rows"] == expected
    assert table.rekey_field.call_count == (1 if fault == "missing" else 2)
    table.file_inventory.assert_not_called()


@pytest.mark.parametrize(
    "interruption",
    ["before_fence", "before_file", "lost_reply", "appeared", "replaced", "wrong_job"],
)
def test_offline_rotation_recovers_first_reservation(
    tmp_path, monkeypatch, interruption
):
    from recovery import lifecycle, managed

    root = tmp_path / "store"
    tables = root / "embedded/tables"
    tables.mkdir(parents=True)
    db, af = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    af.open.return_value = nullcontext(db)
    plan = rotation()
    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    table = db.protected_table.return_value
    candidate = tables / f"4-{'ab' * 16}.aflite"

    def page(**kwargs):
        if table.rekey_field.call_count == 1:
            pending_rotation(table)
            job = table.policy.return_value["field_rekey"]
            if interruption == "before_fence":
                job["source_fenced"] = False
            if interruption in ("lost_reply", "replaced", "wrong_job"):
                candidate.write_bytes(b"page")
            raise OSError("interrupted first page")
        table.policy.return_value["field_rekey"]["source_fenced"] = True
        if interruption == "replaced":
            replacement = tmp_path / "other"
            replacement.write_bytes(candidate.read_bytes())
            replacement.replace(candidate)
        else:
            candidate.write_bytes(b"same page")
        assert kwargs["after_rows"] == 0
        return dict(
            rows_copied=2,
            complete=False,
            cancelled=False,
            file_id=plan["expected_file_id"],
        )

    def step():
        pin = managed.StorePin(root, None)

        def check():
            if interruption == "appeared" and pin.active is not None:
                candidate.write_bytes(b"unexpected")
            pin.check()

        return lifecycle.advance_offline(
            root,
            {},
            {},
            plan,
            path,
            operator_secret=secret,
            store=pin.identity,
            store_pin=pin,
            check_current=check,
        )

    table.rekey_field.side_effect = page
    with pytest.raises(OSError, match="interrupted first page"):
        step()
    intent = path.read_bytes()
    assert json.loads(intent)["phase"] == "planned"
    if interruption == "wrong_job":
        table.policy.return_value["field_rekey"]["field_key_id"] = "other"
    if interruption in ("appeared", "replaced", "wrong_job"):
        with pytest.raises(
            ValueError, match="active generation changed|rotation reservation"
        ):
            step()
        assert path.read_bytes() == intent
        assert table.rekey_field.call_count == (2 if interruption == "replaced" else 1)
    else:
        receipt = step()
        assert receipt["phase"] == "copying" and receipt["file_id"] == "ab" * 16
        assert receipt["rows"] == 2
    table.file_inventory.assert_not_called()


def test_rotation_first_retry_requires_same_successor_without_mount(tmp_path):
    db = Mock()
    table = db.protected_table.return_value
    plan = rotation()
    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    pending_rotation(table)
    table.rekey_field.side_effect = OSError("interrupted first page")
    with pytest.raises(OSError, match="interrupted first page"):
        advance(db, plan, path, operator_secret=secret)
    intent = path.read_bytes()

    def changed(**kwargs):
        table.policy.return_value["field_rekey"] = rotation_job(plan, "cd" * 16)
        return dict(
            rows_copied=2,
            complete=False,
            cancelled=False,
            file_id=plan["expected_file_id"],
        )

    table.rekey_field.side_effect = changed
    with pytest.raises(ValueError, match="rotation successor changed"):
        advance(db, plan, path, operator_secret=secret)
    assert path.read_bytes() == intent


@pytest.mark.parametrize("fault", ["inventory", "source_inventory", "close"])
def test_rotation_freezes_the_last_page_before_acknowledging_cutover(
    tmp_path, monkeypatch, fault
):
    from contextlib import contextmanager
    from recovery import lifecycle, managed

    root = tmp_path / "store"
    tables = root / "embedded/tables"
    tables.mkdir(parents=True)
    db, af = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    table = db.protected_table.return_value
    plan = rotation()
    pending_rotation(table, root)
    version = "ab" * 16
    candidate = tables / f"4-{version}.aflite"
    path = tmp_path / "receipt"
    secret = secrets.token_bytes(32)

    @contextmanager
    def opened(*args, **kwargs):
        yield db
        if table.rekey_field.call_count == 1:
            # The source writer can still checkpoint. Native code has
            # already closed the page's candidate before returning.
            (tables / "4.aflite").write_bytes(b"source checkpoint")
        elif fault == "close":
            candidate.write_bytes(b"changed after verification")

    def page(**kwargs):
        if table.rekey_field.call_count == 1:
            candidate.write_bytes(b"first page synced")
            return dict(
                file_id=plan["expected_file_id"],
                rows_copied=2,
                cancelled=False,
                complete=False,
            )
        if kwargs["stage_only"]:
            assert kwargs["after_rows"] == 2
            candidate.write_bytes(b"last page synced")
            return dict(
                file_id=plan["expected_file_id"],
                staged_file_id=version,
                rows_copied=3,
                cancelled=False,
                complete=False,
            )
        assert kwargs["verified_successor"] == dict(file_id=version, rows_copied=3)
        assert json.loads(path.read_bytes())["phase"] == "staged"
        candidate.write_bytes(b"published")
        table.policy.return_value.update(
            field_rekey=rotation_job(plan, rows=3),
            retired_generations=dict(files=[rotation_source(plan)]),
        )
        table.file_inventory.return_value = dict(
            table_id=4,
            file_generations=[
                dict(role="active", version=version, presence="file"),
                dict(role="retired", version=None, presence="file"),
            ],
        )
        return dict(file_id=version, rows_copied=3, cancelled=False, complete=True)

    def dependencies(**kwargs):
        if table.key_dependencies.call_count == 2:
            if fault == "inventory":
                candidate.write_bytes(b"changed during verification")
            if fault == "source_inventory":
                replacement = tmp_path / "replaced_source"
                replacement.write_bytes(b"source checkpoint")
                replacement.replace(tables / "4.aflite")
        return dict(
            file_id=version, file_wrapping_key_id="new", field_wrapping_key_id="new"
        )

    def step():
        pin = managed.StorePin(root, None)
        return lifecycle.advance_offline(
            root,
            {},
            {},
            plan,
            path,
            operator_secret=secret,
            store=pin.identity,
            store_pin=pin,
            check_current=pin.check,
        )

    af.open.side_effect = opened
    table.rekey_field.side_effect = page
    table.key_dependencies.side_effect = dependencies
    assert step()["rows"] == 2
    changed = "predecessor" if fault == "source_inventory" else "active generation"
    with pytest.raises(ValueError, match=f"managed {changed} changed"):
        step()
    # A lost close reply can leave the member ahead of the caller. Either
    # checkpoint must recover the signed cutover without running another page.
    phase = "complete" if fault == "close" else "staged"
    assert json.loads(path.read_bytes())["phase"] == phase
    fault = None
    candidate.write_bytes(b"published")
    assert step()["phase"] == "complete"
    assert table.rekey_field.call_count == 3


@pytest.mark.parametrize("fault", ["rotate", "cancel", "reappear"])
def test_offline_rotation_first_receipt_survives_close(tmp_path, monkeypatch, fault):
    from contextlib import contextmanager
    from recovery import lifecycle, managed

    root = tmp_path / "store"
    tables = root / "embedded/tables"
    tables.mkdir(parents=True)
    secret = secrets.token_bytes(32)
    path = tmp_path / "checkpoint"
    plan = rotation()
    cancel = fault != "rotate"
    version = "cc" * 16
    active = None if cancel else version
    target = tables / f"4-{version}.aflite"
    current = tables / "4.aflite" if cancel else target
    current.write_bytes(b"active")
    db = Mock()
    table = db.protected_table.return_value
    file_id = plan["expected_file_id"] if cancel else version
    table.key_dependencies.return_value = {
        "file_id": file_id,
        "file_wrapping_key_id": "new",
        "field_wrapping_key_id": "new",
    }
    files = [{"role": "active", "presence": "file", "version": active}]
    policy = {"policy": {"table_id": 4}}
    if not cancel:
        policy["field_rekey"] = rotation_job(plan, version, rows=0)
        policy["retired_generations"] = dict(files=[rotation_source(plan)])
        files.append(dict(role="retired", presence="file", version=None))
        (tables / "4.aflite").write_bytes(b"retained")
    table.file_inventory.return_value = {"table_id": 4, "file_generations": files}
    table.policy.return_value = policy
    result = {
        "cancelled": cancel,
        "complete": not cancel,
        "rows_copied": 0,
        "file_id": file_id,
    }
    if cancel:
        result["cleanup"] = "removed"
        files.append({"role": "cancelled", "version": version, "presence": "missing"})
        policy["retired_generations"] = {
            "files": [
                {
                    "version": bytes.fromhex(version),
                    "keys": {
                        "file_id": bytes.fromhex(version),
                        "file_wrapping_key_id": "new",
                        "field_wrapping_key_id": "new",
                    },
                    "cancelled_rekey": {
                        "operation_id": bytes.fromhex(plan["operation_id"]),
                        "source_file_id": bytes.fromhex(plan["expected_file_id"]),
                    },
                }
            ]
        }

    def turn(**kwargs):
        if kwargs.get("stage_only", False):
            policy["field_rekey"]["rows_copied"] = None
            return dict(
                result,
                file_id=plan["expected_file_id"],
                staged_file_id=version,
                complete=False,
            )
        if not cancel:
            assert kwargs["verified_successor"] == dict(file_id=version, rows_copied=0)
            policy["field_rekey"]["rows_copied"] = 0
        return result

    table.rekey_field.side_effect = turn

    @contextmanager
    def swap(*args, **kwargs):
        yield db
        if fault == "reappear":
            target.write_bytes(b"cancelled")
        else:
            replacement = tmp_path / "new"
            replacement.write_bytes(current.read_bytes())
            replacement.replace(current)

    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    af.open.side_effect = swap

    def step():
        store = managed.StorePin(root, None)
        return lifecycle.advance_offline(
            root,
            {},
            {},
            plan,
            path,
            operator_secret=secret,
            store=store.identity,
            check_current=store.check,
            store_pin=store,
            cancel=cancel,
        )

    with pytest.raises(
        ValueError, match="managed (active generation|predecessor) changed"
    ):
        step()
    # The native action and receipt were durable before close failed. Retry
    # verifies the store again without a second rotation or cleanup.
    af.open.side_effect = None
    af.open.return_value = nullcontext(db)
    if fault == "reappear":
        with pytest.raises(ValueError, match="managed predecessor changed"):
            step()
        target.unlink()
    assert step()["phase"] == ("cancelled" if cancel else "complete")
    assert table.rekey_field.call_count == (1 if cancel else 2)


@pytest.mark.parametrize("fenced", [False, True])
@pytest.mark.parametrize("fault", ["replace", "disappear", "replace_record"])
def test_cancel_before_first_rotation_receipt_binds_reservation(
    tmp_path, fenced, fault
):
    db = Mock()
    table = db.protected_table.return_value
    plan = rotation()
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    version = "ab" * 16
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])

    def step(cancel=False):
        return advance(db, plan, path, operator_secret=secret, cancel=cancel)

    def interrupt(**kwargs):
        table.policy.return_value = dict(
            field_rekey=dict(rotation_job(plan), source_fenced=fenced)
        )
        raise OSError("lost first page")

    table.rekey_field.side_effect = interrupt
    with pytest.raises(OSError, match="lost first page"):
        step()
    table.rekey_field.side_effect = OSError("lost cancellation")
    with pytest.raises(OSError, match="lost cancellation"):
        step(cancel=True)
    intent = path.read_bytes()
    state = json.loads(intent)
    assert state["phase"] == "cancelling" and state["file_id"] == version
    assert "rows" not in state

    def cancelled(file_id):
        record = dict(
            version=bytes.fromhex(file_id),
            keys=dict(
                file_id=bytes.fromhex(file_id),
                file_wrapping_key_id="new",
                field_wrapping_key_id="new",
            ),
            cancelled_rekey=dict(
                operation_id=bytes.fromhex(plan["operation_id"]),
                source_file_id=bytes.fromhex(plan["expected_file_id"]),
            ),
        )
        return dict(retired_generations=dict(files=[record]))

    table.rekey_field.reset_mock()
    table.policy.return_value = {
        "replace": dict(field_rekey=rotation_job(plan, "cd" * 16)),
        "disappear": {},
        "replace_record": cancelled("cd" * 16),
    }[fault]
    with pytest.raises(ValueError, match="rotation successor changed"):
        step(cancel=True)
    assert path.read_bytes() == intent
    table.rekey_field.assert_not_called()

    table.policy.return_value = cancelled(version)
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version=None, presence="file"),
            dict(role="cancelled", version=version, presence="missing"),
        ]
    )
    table.rekey_field.side_effect = None
    table.rekey_field.return_value = dict(
        cancelled=True,
        complete=False,
        rows_copied=0,
        cleanup="absent",
        file_id=plan["expected_file_id"],
    )
    receipt = step(cancel=True)
    assert receipt["phase"] == "cancelled" and receipt["cancelled_version"] == version
    assert step(cancel=True) == receipt
    table.rekey_field.assert_called_once()


def test_rotate_checkpoint_and_cancel(tmp_path, lifecycle_clock):
    db = Mock()
    table = db.protected_table.return_value
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    plan = rotation()
    pending_rotation(table)

    def run(**kwargs):
        return advance(db, plan, path, operator_secret=secret, **kwargs)

    assert run(dry_run=True)["phase"] == "planned"
    assert not path.exists() and not db.mock_calls
    table.rekey_field.return_value = dict(
        rows_copied=2, cancelled=False, complete=False, file_id="bb" * 16
    )
    assert run()["rows"] == 2
    before = path.stat()
    assert run(dry_run=True)["rows"] == 2
    assert path.stat().st_mtime_ns == before.st_mtime_ns
    table.rekey_field.assert_called_once()
    with pytest.raises(ValueError, match="operator secret required"):
        advance(None, plan, path, operator_secret=None, dry_run=True)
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
    table.rekey_field.return_value = dict(
        cancelled=True, complete=False, rows_copied=0, cleanup="deferred"
    )
    with pytest.raises(ValueError, match="deferred"):
        run(cancel=True, deadline=lifecycle_clock() + 1.125)
    cleanup = table.rekey_field.call_args.kwargs
    assert cleanup["timeout_ms"] == 1125 and "max_batch_bytes" not in cleanup
    with pytest.raises(ValueError, match="explicit cancellation"):
        run()
    with pytest.raises(ValueError, match="explicit cancellation"):
        run(dry_run=True)
    assert run(dry_run=True, cancel=True)["phase"] == "cancelling"
    intent = path.stat()
    calls = table.rekey_field.call_count
    table.key_dependencies.return_value = dict(file_id="cc" * 16)
    with pytest.raises(ValueError, match="source changed before cancellation"):
        run(cancel=True)
    assert table.rekey_field.call_count == calls
    assert os.path.samestat(path.stat(), intent)
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
    table.rekey_field.return_value = dict(
        cancelled=True, complete=False, rows_copied=0, file_id=plan["expected_file_id"]
    )
    with pytest.raises(ValueError, match="unconfirmed rotation cleanup"):
        run(cancel=True)
    table.rekey_field.return_value["cleanup"] = "absent"
    version = "ab" * 16
    stale = dict(role="cancelled", presence="missing", version=version)
    table.file_inventory.return_value = dict(
        file_generations=[dict(role="active", presence="file", version=None), stale]
    )
    table.policy.return_value = {}
    with pytest.raises(ValueError, match="missing cancellation record"):
        run(cancel=True)
    assert os.path.samestat(path.stat(), intent)
    assert path.stat().st_mtime_ns == intent.st_mtime_ns
    record = dict(
        version=list(bytes.fromhex(version)),
        keys=dict(
            file_id=list(bytes.fromhex(version)),
            file_wrapping_key_id="new",
            field_wrapping_key_id="new",
        ),
        cancelled_rekey=dict(
            operation_id=list(bytes.fromhex(plan["operation_id"])),
            source_file_id=list(bytes.fromhex(plan["expected_file_id"])),
        ),
    )
    table.policy.return_value = dict(retired_generations=dict(files=[record]))

    # A prior cleanup can leave only a signed cancellation. Its operation
    # and keys alone cannot authorize removing a different generation.
    table.rekey_field.reset_mock()
    record["version"] = record["keys"]["file_id"] = [17] * 16
    with pytest.raises(ValueError, match="missing cancellation record"):
        run(cancel=True)
    table.rekey_field.assert_not_called()
    record["version"] = record["keys"]["file_id"] = list(bytes.fromhex(version))

    # A cancelled file may return while the signed policy is being read.
    # The active envelope is unchanged and cannot attest physical cleanup.
    def reject_reappearance(*, cancel):
        before_retry = path.read_bytes()
        inventory = table.file_inventory.return_value

        def reappear():
            if cancel and not table.rekey_field.called:
                return table.policy.return_value
            active, removed = inventory["file_generations"]
            table.file_inventory.return_value = dict(
                file_generations=[active, dict(removed, presence="file")]
            )
            return table.policy.return_value

        table.policy.side_effect = reappear
        with pytest.raises(ValueError, match="generation inventory changed"):
            run(cancel=cancel)
        assert path.read_bytes() == before_retry
        table.policy.side_effect = None
        table.file_inventory.return_value = inventory

    reject_reappearance(cancel=True)
    assert os.path.samestat(path.stat(), intent)
    # Stable envelopes and a missing candidate cannot replace a signed
    # cancellation record that disappears during the confirmation read.
    table.policy.side_effect = [
        table.policy.return_value,
        table.policy.return_value,
        {},
    ]
    with pytest.raises(ValueError, match="managed policy changed"):
        run(cancel=True)
    assert os.path.samestat(path.stat(), intent)
    table.policy.side_effect = None
    cancelled = run(cancel=True)
    assert (
        cancelled["phase"] == "cancelled" and cancelled["cancelled_version"] == version
    )
    table.rekey_field.reset_mock()
    reject_reappearance(cancel=False)
    assert run() == cancelled
    record["keys"]["file_wrapping_key_id"] = "other"
    with pytest.raises(ValueError, match="identity changed"):
        run()
    record["keys"]["file_wrapping_key_id"] = "new"
    stale["presence"] = "file"
    with pytest.raises(ValueError, match="cleanup unverified"):
        run()
    table.rekey_field.assert_not_called()
    path.write_text(json.dumps(dict(json.loads(path.read_text()), phase="planned")))
    with pytest.raises(ValueError, match="unauthenticated"):
        run()


@pytest.mark.parametrize(
    "change",
    [
        dict(complete=True),
        dict(complete=0),
        dict(rows_copied=False),
        dict(rows_copied=1),
    ],
)
def test_contradictory_cancellation_preserves_retry_intent(tmp_path, change):
    db = Mock()
    table = db.protected_table.return_value
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    plan = rotation()
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
    table.file_inventory.return_value = dict(
        file_generations=[dict(role="active", version=None, presence="file")]
    )
    table.policy.return_value = {}
    result = dict(
        cancelled=True, complete=False, rows_copied=0, file_id=plan["expected_file_id"]
    )
    table.rekey_field.return_value = dict(result, **change)
    with pytest.raises(ValueError, match="invalid rotation cancellation"):
        advance(db, plan, path, operator_secret=secret, cancel=True)
    assert json.loads(path.read_bytes())["phase"] == "cancelling"
    # An intent to cancel without a reservation cannot acquire one on retry.
    table.policy.return_value = dict(field_rekey=rotation_job(plan))
    with pytest.raises(ValueError, match="rotation successor changed"):
        advance(db, plan, path, operator_secret=secret, cancel=True)
    table.rekey_field.assert_called_once()
    table.policy.return_value = {}
    table.rekey_field.return_value = result
    saved = advance(db, plan, path, operator_secret=secret, cancel=True)
    assert saved["phase"] == "cancelled" and saved["cancelled_version"] is None


@pytest.mark.parametrize("fault", ["sync", "replace", "directory"])
def test_lifecycle_requires_durable_resume_before_next_page(
    tmp_path, monkeypatch, fault
):
    db = Mock()
    table = db.protected_table.return_value
    pending_rotation(table)
    table.rekey_field.return_value = dict(
        rows_copied=2, cancelled=False, complete=False, file_id="bb" * 16
    )
    secret = secrets.token_bytes(32)
    root = tmp_path / "state"
    root.mkdir()
    path = root / "member"
    plan = rotation()
    assert advance(db, plan, path, operator_secret=secret)["rows"] == 2
    sync = os.fsync

    def interrupted(fd):
        if fault == "sync":
            raise OSError("unsynced resume")
        sync(fd)
        if fault == "directory":
            root.rename(tmp_path / "original")
            root.mkdir()
            return
        other = root / "other"
        other.write_bytes(path.read_bytes())
        other.chmod(0o600)
        other.replace(path)

    monkeypatch.setattr(os, "fsync", interrupted)
    with pytest.raises(
        (ValueError, OSError), match="unsynced resume|checkpoint.*changed"
    ):
        advance(db, plan, path, operator_secret=secret)
    table.rekey_field.assert_called_once()


@pytest.mark.parametrize("during", ["native", "staging", "preflight"])
@pytest.mark.parametrize("fault", ["replace", "delete", "rewrite"])
def test_resume_never_overwrites_changed_cursor(tmp_path, monkeypatch, during, fault):
    db = Mock()
    table = db.protected_table.return_value
    pending_rotation(table)
    secret = secrets.token_bytes(32)
    path = tmp_path / "cursor"
    plan = rotation()
    receipt = dict(
        rows_copied=2, cancelled=False, complete=False, file_id=plan["expected_file_id"]
    )
    table.rekey_field.return_value = receipt
    assert advance(db, plan, path, operator_secret=secret)["rows"] == 2
    original = path.read_bytes()
    table.rekey_field.reset_mock()

    def change():
        if fault == "delete":
            path.unlink()
        elif fault == "rewrite":
            path.write_bytes(original + b" ")
        else:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(original)
            replacement.chmod(0o600)
            replacement.replace(path)

    def next_page(**kwargs):
        if during == "native":
            change()
        return dict(receipt, rows_copied=4)

    sync = os.fsync

    def after_sync(fd):
        sync(fd)
        if during == "staging" and table.rekey_field.called:
            change()

    table.rekey_field.side_effect = next_page
    monkeypatch.setattr(os, "fsync", after_sync)
    with pytest.raises(ValueError, match="checkpoint changed"):
        advance(
            db,
            plan,
            path,
            operator_secret=secret,
            check_current=change if during == "preflight" else None,
        )
    assert table.rekey_field.call_count == int(during != "preflight")
    assert not list(tmp_path.glob(".lifecycle-*"))
    if fault == "delete":
        assert not path.exists()
    else:
        assert path.read_bytes() == original + (b" " if fault == "rewrite" else b"")


@pytest.mark.parametrize("fault", ["remove", "same_bytes"])
def test_lost_initial_intent_stops_before_native_operation(
    tmp_path, monkeypatch, fault
):
    from recovery import lifecycle

    db = Mock()
    save = lifecycle._save

    def remove_after_sync(path, *args):
        saved = save(path, *args)
        if fault == "remove":
            path.unlink()
        else:
            copy = tmp_path / "copy"
            copy.write_bytes(path.read_bytes())
            copy.chmod(0o600)
            copy.replace(path)
        return saved

    monkeypatch.setattr(lifecycle, "_save", remove_after_sync)
    with pytest.raises(ValueError, match="checkpoint changed after publication"):
        advance(
            db, rotation(), tmp_path / "cursor", operator_secret=secrets.token_bytes(32)
        )
    db.protected_table.assert_not_called()


@pytest.mark.parametrize(
    "invalid",
    [
        dict(table="default"),
        dict(table="docs\x00suffix"),
        dict(table="é" * 513),
        dict(source="source\x00suffix"),
        dict(source_sha256="00" * 32),
        dict(source_sha256=hashlib.sha256(b"").hexdigest()),
    ],
)
def test_invalid_native_migration_target_never_pins_a_plan(tmp_path, invalid):
    plan = dict(
        operation="migrate",
        table="é" * 512,
        schema={"storage_mode": "protected_document"},
        source="source",
        source_sha256="ea" * 32,
    )
    checkpoint = tmp_path / "receipt"
    expected = (
        "invalid lifecycle table"
        if "table" in invalid
        else "invalid migration target or source"
    )
    for dry_run in [True, False]:
        with pytest.raises(ValueError, match=expected):
            advance(
                None,
                dict(plan, **invalid),
                checkpoint,
                operator_secret=secrets.token_bytes(32),
                dry_run=dry_run,
            )
        assert not checkpoint.exists()
    preview = advance(None, plan, checkpoint, operator_secret=None, dry_run=True)
    assert preview["phase"] == "planned"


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
@pytest.mark.parametrize("rewrap", [False, True])
def test_embedded_lifecycle(tmp_path, monkeypatch, rewrap):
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
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        (job,) = db.pending_plaintext_migrations(operator_secret=secret)
        assert staged["staged_file_sha256"] == job["file_sha256"]
        assert staged["table_id"] == job["table_id"]
        assert staged["stage_id"] == job["stage_id"]
    source.unlink()
    from recovery import lifecycle

    save = lifecycle._save

    def interrupted(path, directory, state, secret, prior, *guards):
        if state["phase"] in {"complete", "cancelled"}:
            raise OSError("lost reply")
        return save(path, directory, state, secret, prior, *guards)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with pytest.raises(OSError, match="lost reply"):
            step(migration)
    assert step(migration)["phase"] == "complete"
    completed = step(migration)
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        active = db.protected_table("docs").key_dependencies(
            operator_secret=secret, include_descriptors=True
        )
    assert completed == dict(
        staged,
        phase="complete",
        active_dependencies_sha256=canonical_json_sha256(active),
    )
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
    (candidate_path,) = (tmp_path / "db" / "embedded" / "tables").glob("*-*.aflite")
    candidate_bytes = candidate_path.read_bytes()
    assert candidate_path.stem.endswith("-" + state["file_id"])
    # Losing the pending file must not create an empty replacement at an
    # acknowledged cursor. Cancellation can still clear the signed fence.
    before = (tmp_path / "aborted").read_bytes()
    missing = tmp_path / "withheld.aflite"
    candidate_path.rename(missing)
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(ValueError, match="rotation successor missing"):
            advance(db, cancelled, tmp_path / "aborted", operator_secret=secret)
    assert not candidate_path.exists() and (tmp_path / "aborted").read_bytes() == before
    if rewrap:
        missing.rename(candidate_path)
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            with pytest.raises(OSError, match="lost reply"):
                advance(
                    db,
                    cancelled,
                    tmp_path / "aborted",
                    operator_secret=secret,
                    cancel=True,
                )
    assert not candidate_path.exists()
    intent = json.loads((tmp_path / "aborted").read_bytes())
    assert intent["phase"] == "cancelling" and intent["file_id"] == state["file_id"]
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        state = advance(
            db, cancelled, tmp_path / "aborted", operator_secret=secret, cancel=True
        )
        assert state["phase"] == "cancelled"
        assert state["cancelled_version"] == intent["file_id"]
    after_cancel = managed.inspect(tmp_path / "db", options, secret)
    (candidate,) = after_cancel["tables"]["docs"]["retired"]
    assert candidate["role"] == "cancelled" and candidate["presence"] == "missing"
    assert candidate["reclaim_plan_sha256"] is None
    assert not candidate_path.exists()
    assert state["cancelled_version"] == candidate["version"]
    # Reintroduce the exact abandoned generation after cleanup. A retry
    # must report it and leave the recovered bytes untouched.
    candidate_path.write_bytes(candidate_bytes)
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(ValueError, match="cleanup unverified"):
            advance(db, cancelled, tmp_path / "aborted", operator_secret=secret)
    assert candidate_path.read_bytes() == candidate_bytes
    recovered = managed.inspect(tmp_path / "db", options, secret)
    (abandoned,) = recovered["tables"]["docs"]["retired"]
    assert abandoned["role"] == "cancelled" and abandoned["presence"] == "file"
    for role in ("file", "field"):
        assert (
            abandoned["key_dependencies"][role]["key_reference"]
            == abandoned[role + "_wrapping_key_id"]
        )
    candidate_path.unlink()
    rotate = dict(rotation(), expected_file_id=staged["file_id"])
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with pytest.raises(OSError, match="lost reply"):
            for _ in range(4):
                step(rotate)
    previous = (tmp_path / "rotate").read_bytes()
    assert json.loads(previous)["phase"] == "staged"
    with pytest.raises(ValueError, match="cannot cancel a verified cutover"):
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
                dict(verify, envelope_sha256="ff" * 32),
                tmp_path / "wrong",
                operator_secret=secret,
            )
    assert step(verify)["phase"] == "complete"
    retire = dict(verify, operation="retire")

    def preview_retirement(**flags):
        return advance(
            None,
            retire,
            tmp_path / "retire",
            operator_secret=secret,
            dry_run=True,
            **flags,
        )

    with pytest.raises(ValueError, match="verify before reclaim"):
        preview_retirement(reclaim=True)
    with pytest.raises(ValueError, match="verify before reclaim"):
        step(retire, reclaim=True)
    verification = step(retire)
    assert verification["phase"] == "verified"
    receipt = (tmp_path / "retire").stat()
    assert step(retire) == verification
    assert os.path.samestat(receipt, (tmp_path / "retire").stat())
    if rewrap:
        # Returning to the original key ID still creates a new envelope.
        with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("docs")
            auth = {"operator_secret": secret}
            before = table.key_dependencies(**auth, include_descriptors=True)
            for target in ("old", "new"):
                assert table.rewrap_key("field", target, **auth)
            after = table.key_dependencies(**auth, include_descriptors=True)
            for key in ("file_id", "file_wrapping_key_id", "field_wrapping_key_id"):
                assert after[key] == before[key]
            previous, current = before["key_dependencies"], after["key_dependencies"]
            assert current["field"] == previous["field"]
            assert current["field_envelope_sha256"] != previous["field_envelope_sha256"]
            assert current["file_envelope_sha256"] == previous["file_envelope_sha256"]
        for plan in (rotate, verify, retire):
            with pytest.raises(ValueError, match="active dependencies changed"):
                step(plan, reclaim=plan is retire)
        assert os.path.samestat(receipt, (tmp_path / "retire").stat())
        # Independent fresh verification must still be able to read the predecessor.
        with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            fresh = advance(db, verify, tmp_path / "fresh", operator_secret=secret)
            assert fresh["active_dependencies_sha256"] == canonical_json_sha256(after)
        return
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with pytest.raises(OSError, match="lost reply"):
            step(retire, reclaim=True)
    with pytest.raises(ValueError, match="explicit reclaim"):
        step(retire)
    with pytest.raises(ValueError, match="explicit reclaim"):
        preview_retirement()
    assert preview_retirement(reclaim=True)["phase"] == "reclaiming"
    assert step(retire, reclaim=True)["phase"] == "complete"
    assert step(retire, reclaim=True)["phase"] == "complete"
    with pytest.raises(ValueError, match="missing predecessor"):
        step(verify)


@pytest.mark.parametrize(
    "fault", ["plan", "ring", "store", "embedded", "tables", "open_table", "after_page"]
)
def test_managed_cli_rechecks_authority_at_durable_boundaries(
    tmp_path, monkeypatch, fault
):
    import managed_lifecycle

    directory = tmp_path / "db"
    (directory / "embedded/tables").mkdir(parents=True)
    secret = tmp_path / "secret"
    secret.write_bytes(secrets.token_bytes(32))
    secret.chmod(0o600)
    options = tmp_path / "options"
    options.write_text(json.dumps(dict(file_keyring="ring", field_keyring="ring")))
    ring = tmp_path / "ring"
    ring.write_text("{}")
    plan = tmp_path / "plan"
    plan.write_text(json.dumps(rotation()))
    checkpoint = tmp_path / "checkpoint"
    db = Mock()
    af = Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    page = db.protected_table.return_value.rekey_field
    pending_rotation(db.protected_table.return_value, directory)

    def step():
        return managed_lifecycle.run(
            [
                "--directory",
                str(directory),
                "--operator-secret-file",
                str(secret),
                "--options",
                str(options),
                "advance",
                "--plan",
                str(plan),
                "--checkpoint",
                str(checkpoint),
            ]
        )

    def copy(**kwargs):
        if fault == "after_page":
            ring.write_text("changed")
        return dict(
            rows_copied=2,
            cancelled=False,
            complete=False,
            file_id=rotation()["expected_file_id"],
        )

    if fault == "open_table":

        def open_table(name):
            ring.write_text("changed")
            return db.protected_table.return_value

        db.protected_table.side_effect = open_table
    page.side_effect = copy
    sync = os.fsync

    def during_sync(fd):
        sync(fd)
        if not os.path.samestat(tmp_path.stat(), os.fstat(fd)):
            return
        if fault == "store":
            directory.rename(tmp_path / "original")
            (directory / "embedded").mkdir(parents=True)
        elif fault in ("embedded", "tables"):
            target = directory / (
                "embedded" if fault == "embedded" else "embedded/tables"
            )
            target.rename(tmp_path / "original")
            target.mkdir()
        elif fault in ("plan", "ring"):
            target = tmp_path / fault
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", during_sync)
        with pytest.raises(ValueError, match="managed (authority|store) changed"):
            step()
    assert json.loads(checkpoint.read_bytes())["phase"] == "planned"
    assert page.call_count == int(fault == "after_page")
    if fault in ("plan", "ring"):
        assert step()["phase"] == "copying"
        page.assert_called_once()


@pytest.mark.parametrize("boundary", ["open", "configure", "lock"])
@pytest.mark.parametrize("kind", ["rotate", "migrate", "recover", "retire"])
def test_first_intent_keeps_admitted_checkpoint_directory(
    tmp_path, monkeypatch, boundary, kind
):
    from recovery import lifecycle

    plan = rotation()
    if kind == "migrate":
        plan = dict(
            operation=kind,
            table="docs",
            source=str(tmp_path / "source"),
            source_sha256="ab" * 32,
            schema={"storage_mode": "protected_document"},
        )
    elif kind != "rotate":
        plan = dict(
            operation=kind,
            table="docs",
            expected_file_id="ab" * 16,
            version=None,
            envelope_sha256="cd" * 32,
        )
    state = tmp_path / "receipts"
    original = tmp_path / "original"
    state.mkdir()
    af = Mock()
    db = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    advance_locked = lifecycle.advance

    def replace(when):
        if when == boundary:
            state.rename(original)
            state.mkdir()

    def open_store(*args, **kwargs):
        replace("open")
        return nullcontext(db)

    def lock(*args, **kwargs):
        replace("lock")
        return advance_locked(*args, **kwargs)

    af.open.side_effect = open_store
    db.configure_protected_tables.side_effect = lambda *a, **kw: replace("configure")
    monkeypatch.setattr(lifecycle, "advance", lock)
    with pytest.raises(ValueError, match="checkpoint directory changed before resume"):
        lifecycle.advance_offline(
            tmp_path / "store",
            {},
            {},
            plan,
            state / "cursor",
            operator_secret=secrets.token_bytes(32),
            store={"name": "offline"},
            check_current=lambda: None,
        )
    assert db.configure_protected_tables.call_count == int(boundary != "open")
    db.protected_table.assert_not_called()
    assert not list(original.iterdir())
    assert not list(state.iterdir())


def _sealed_import(db, receipt):
    pending = db.pending_plaintext_migrations.return_value
    db.pending_plaintext_migrations.return_value = []

    def copy(name, schema, **kw):
        assert kw["stage_only"] and kw["after_rows"] == 0
        assert 0 < kw["timeout_ms"] <= 300_000
        assert 0 < kw["max_batch_bytes"] <= 2 << 20
        assert receipt["rows"] <= kw["max_rows"] <= 256
        pending[0]["operation_id"] = kw["operation_id"]
        db.pending_plaintext_migrations.return_value = pending
        return dict(receipt, verified=True)

    db.migrate_plaintext_table.side_effect = copy
    db.finish_plaintext_migration.return_value = receipt


def _sealed_migration(tmp_path):
    db = Mock()
    table = db.protected_table.return_value
    plan = dict(
        operation="migrate",
        table="docs",
        schema={"storage_mode": "protected_document"},
        source=str(tmp_path / "source"),
        source_sha256="ab" * 32,
    )
    receipt = dict(file_id="cd" * 16, source_sha256=plan["source_sha256"], rows=3)
    Path(plan["source"]).write_bytes(b"source")
    db.list_tables.return_value = []
    db.pending_plaintext_migrations.return_value = [
        dict(
            receipt,
            table="docs",
            table_id=4,
            stage_id="af" * 16,
            state="verified",
            file_sha256="ef" * 32,
        )
    ]
    _sealed_import(db, receipt)
    table.key_dependencies.return_value = dict(file_id=receipt["file_id"])
    table.file_inventory.return_value = dict(
        table_id=4, file_generations=[dict(role="active", presence="file")]
    )
    table.policy.return_value = dict(policy=dict(table_id=4))
    return db, plan


@pytest.mark.parametrize("boundary", ["stage", "publish"])
def test_migration_rechecks_cursor_after_native_preflight(tmp_path, boundary):
    secret = secrets.token_bytes(32)
    cursor = tmp_path / "checkpoint"
    db, plan = _sealed_migration(tmp_path)

    def step():
        return advance(db, plan, cursor, operator_secret=secret)

    preflight = db.protected_table
    if boundary == "publish":
        assert step()["phase"] == "staged"
        db.migrate_plaintext_table.reset_mock()
        preflight = db.pending_plaintext_migrations

    def replace_cursor(*args, **kwargs):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(cursor.read_bytes())
        replacement.chmod(0o600)
        replacement.replace(cursor)
        return preflight.return_value

    preflight.side_effect = replace_cursor
    with pytest.raises(ValueError, match="checkpoint changed during operation"):
        step()
    db.migrate_plaintext_table.assert_not_called()
    preflight.side_effect = None
    if boundary == "publish":
        db.list_tables.side_effect = [[], ["docs"]]
    assert step()["phase"] == ("staged" if boundary == "stage" else "complete")
    if boundary == "stage":
        db.migrate_plaintext_table.assert_called_once()
        db.finish_plaintext_migration.assert_not_called()
    else:
        db.migrate_plaintext_table.assert_not_called()
        db.finish_plaintext_migration.assert_called_once()
        assert db.finish_plaintext_migration.call_args.kwargs["publish"]


@pytest.mark.parametrize(
    "change",
    [
        {"stage_id": None},
        {"stage_id": "incomplete"},
        {"stage_id": "bf" * 16},
        {"operation_id": "de" * 16},
        {"table_id": 7},
        {"state": "copying", "file_sha256": None},
        {"state": "copying"},
        {"state": "cancelling"},
        {"state": None},
        {"rows": False},
        {"rows": 0.0},
        {"file_sha256": None},
        {"file_sha256": "ab"},
        {"file_sha256": "aa" * 32},
        "table_id",
        "file_id",
        "stage_id",
    ],
)
def test_migration_resume_requires_verified_native_stage(tmp_path, change):
    # A valid empty import and an interrupted copy can both have zero rows.
    # Only the verified reservation can publish after the source is unmounted.
    db = Mock()
    secret = secrets.token_bytes(32)
    cursor = tmp_path / "checkpoint"
    plan = dict(
        operation="migrate",
        table="docs",
        schema={"storage_mode": "protected_document"},
        source=str(tmp_path / "offline"),
        source_sha256="ab" * 32,
    )
    receipt = dict(file_id="cd" * 16, source_sha256=plan["source_sha256"], rows=0)
    from recovery import lifecycle

    source = Path(plan["source"])
    source.write_bytes(b"source")
    initial = lifecycle._initial(plan, "migrate", None, checkpoint=cursor)
    db.migrate_plaintext_table.return_value = dict(receipt, verified=True)
    db.finish_plaintext_migration.return_value = receipt
    db.list_tables.return_value = []
    table = db.protected_table.return_value
    table.key_dependencies.return_value = dict(file_id=receipt["file_id"])
    table.file_inventory.return_value = dict(
        table_id=4, file_generations=[dict(role="active", presence="file")]
    )
    table.policy.return_value = dict(policy=dict(table_id=4))
    verified = dict(
        receipt,
        table="docs",
        operation_id=lifecycle._member_owner(initial),
        table_id=4,
        stage_id="af" * 16,
        state="verified",
        file_sha256="ef" * 32,
    )
    # A native return without a matching authenticated catalog reservation
    # must leave the durable intent retryable, never advance it to staged.
    for digest in (None, "00" * 32, hashlib.sha256(b"").hexdigest()):
        db.pending_plaintext_migrations.return_value = [
            dict(verified, file_sha256=digest)
        ]
        with pytest.raises(ValueError, match="digest"):
            advance(db, plan, cursor, operator_secret=secret)
        assert json.loads(cursor.read_bytes())["phase"] == "planned"
    db.pending_plaintext_migrations.return_value = [verified]
    source.unlink()
    staged = advance(db, plan, cursor, operator_secret=secret)
    assert staged["phase"] == "staged"
    assert staged["staged_file_sha256"] == verified["file_sha256"]
    assert staged["stage_id"] == verified["stage_id"]
    assert staged["table_id"] == verified["table_id"]
    original = cursor.read_bytes()
    db.migrate_plaintext_table.reset_mock()
    db.finish_plaintext_migration.reset_mock()
    sibling = dict(
        verified, table="other", table_id=5, file_id="21" * 16, stage_id="31" * 16
    )
    if isinstance(change, str):
        # A different import can read the same export, but cannot own the
        # approved file, private stage or destination table of this one.
        jobs = [verified, dict(sibling, **{change: verified[change]})]
    else:
        jobs = [dict(verified, **change)]
    db.pending_plaintext_migrations.return_value = jobs
    with pytest.raises(ValueError):
        advance(db, plan, cursor, operator_secret=secret)
    db.migrate_plaintext_table.assert_not_called()
    db.finish_plaintext_migration.assert_not_called()
    assert cursor.read_bytes() == original

    db.pending_plaintext_migrations.return_value = [verified, sibling]
    db.list_tables.side_effect = [[], ["docs"]]
    assert advance(db, plan, cursor, operator_secret=secret)["phase"] == "complete"
    db.migrate_plaintext_table.assert_not_called()
    db.finish_plaintext_migration.assert_called_once()
    assert db.finish_plaintext_migration.call_args.kwargs["publish"] is True


@pytest.mark.parametrize("lost_reply", [False, True])
def test_migration_confirms_publication_after_inventory(tmp_path, lost_reply):
    secret = secrets.token_bytes(32)
    cursor = tmp_path / "checkpoint"
    db = Mock()
    plan = {
        "operation": "migrate",
        "table": "docs",
        "schema": {"storage_mode": "protected_document"},
        "source": str(tmp_path / "source"),
        "source_sha256": "ab" * 32,
    }
    receipt = {"file_id": "cd" * 16, "source_sha256": plan["source_sha256"], "rows": 3}
    Path(plan["source"]).write_bytes(b"source")
    db.pending_plaintext_migrations.return_value = [
        dict(
            receipt,
            table="docs",
            table_id=4,
            stage_id="af" * 16,
            state="verified",
            file_sha256="ef" * 32,
        )
    ]
    _sealed_import(db, receipt)
    table = db.protected_table.return_value
    table.key_dependencies.return_value = {"file_id": receipt["file_id"]}
    table.file_inventory.return_value = {
        "table_id": 4,
        "file_generations": [{"role": "active", "presence": "file", "version": None}],
    }
    table.policy.return_value = {"policy": {"table_id": 4}}
    pin = Mock()

    def step():
        return advance(db, plan, cursor, operator_secret=secret, pin_active=pin)

    assert step()["phase"] == "staged"
    staged = cursor.read_bytes()
    db.migrate_plaintext_table.reset_mock()
    # An existing handle still sees the active file after the catalog entry
    # disappears, including on a retry that already observed publication.
    db.list_tables.side_effect = [["docs"] if lost_reply else [], []]
    with pytest.raises(ValueError, match="no longer published"):
        step()
    assert cursor.read_bytes() == staged
    db.migrate_plaintext_table.assert_not_called()
    assert db.finish_plaintext_migration.call_count == int(not lost_reply)
    db.finish_plaintext_migration.reset_mock()
    db.list_tables.side_effect = None
    db.list_tables.return_value = ["docs"]
    # A lost publication reply leaves no reservation to query. Reopening a
    # different table with the same active file cannot complete this plan.
    table.file_inventory.return_value["table_id"] = 7
    table.policy.return_value["policy"]["table_id"] = 7
    with pytest.raises(ValueError, match="migration table"):
        step()
    assert cursor.read_bytes() == staged
    table.file_inventory.return_value["table_id"] = 4
    table.policy.return_value["policy"]["table_id"] = 4
    pin.reset_mock()
    assert step()["phase"] == "complete"
    assert pin.call_args_list == [mock_call(4, None)] * 2
    db.migrate_plaintext_table.assert_not_called()
    db.finish_plaintext_migration.assert_not_called()


def test_scope_binds_checkpoint_to_store(tmp_path):
    import managed_lifecycle

    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(rotation()))
    db = Mock()
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "rotation"
    directory = tmp_path / "db"
    directory.mkdir()
    args = [
        "--directory",
        str(directory),
        "--options",
        "unused",
        "--operator-secret-file",
        "unused",
        "advance",
        "--plan",
        str(plan),
        "--dry-run",
        "--checkpoint",
    ]
    # A plan-only preview must reject a checkpoint under the store, even
    # when the first receipt and operator key files do not exist yet.
    alias = tmp_path / "alias"
    alias.symlink_to(directory, target_is_directory=True)
    for location in (directory, alias):
        with pytest.raises(ValueError, match="checkpoints outside the store"):
            managed_lifecycle.run([*args, str(location / "rotation")])
    preview = managed_lifecycle.run([*args, str(checkpoint)])
    assert preview["phase"] == "planned" and not checkpoint.exists()
    pending_rotation(db.protected_table.return_value)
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
    if kind == "rotate":
        table.policy.return_value["field_rekey"] = rotation_job(plan, file_id, rows=42)
        table.policy.return_value["retired_generations"]["files"] = [
            rotation_source(plan)
        ]
        table.file_inventory.return_value["file_generations"][0]["version"] = file_id

    def retry():
        return advance(db, plan, path, operator_secret=secret, reclaim=kind == "retire")

    state = advance(db, plan, path, operator_secret=secret, dry_run=True)
    state["phase"] = "complete"
    state["active_dependencies_sha256"] = canonical_json_sha256(keys)
    if kind != "retire":
        state.update(file_id=file_id, rows=42)
    if kind == "migrate":
        state.update(staged_file_sha256="ef" * 32, stage_id="af" * 16, table_id=4)
        table.file_inventory.return_value["table_id"] = 4
        table.policy.return_value["policy"] = dict(table_id=4)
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
        db.protected_table.reset_mock()
        for preview in (True, False):
            with pytest.raises(ValueError, match="cannot cancel published member"):
                advance(
                    db, plan, path, operator_secret=secret, cancel=True, dry_run=preview
                )
        db.protected_table.assert_not_called()
        assert os.path.samestat(path.stat(), original)
        # Matching key labels alone cannot turn the source into a successor.
        stale = tmp_path / "stale"
        keys["file_id"] = plan["expected_file_id"]
        stale.write_bytes(
            lifecycle._checkpoint_bytes(
                dict(
                    state,
                    file_id=keys["file_id"],
                    checkpoint_location_sha256=lifecycle._checkpoint_scope(stale),
                ),
                secret,
            )
        )
        stale.chmod(0o600)
        with pytest.raises(ValueError, match="rotation did not publish"):
            advance(db, plan, stale, operator_secret=secret)
        keys["file_id"] = file_id
        job = table.policy.return_value["field_rekey"]
        job["rows_copied"] = 41
        with pytest.raises(ValueError, match="rotation reservation changed"):
            retry()
        job["rows_copied"] = 42
        job["successor"]["file_id"] = [17] * 16
        with pytest.raises(ValueError, match="published rotation successor changed"):
            retry()
        job["successor"]["file_id"] = list(bytes.fromhex(file_id))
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


@pytest.mark.parametrize("fault", ["sync", "replace", "publishing"])
def test_completed_retirement_requires_durable_receipt(tmp_path, monkeypatch, fault):
    from recovery import lifecycle

    plan = dict(
        operation="retire",
        table="docs",
        expected_file_id="aa" * 16,
        version=None,
        envelope_sha256="ee" * 32,
    )
    store = [str(tmp_path), 123, 456, "alice"]
    secret = secrets.token_bytes(32)
    path = tmp_path / "retired"
    state = dict(
        lifecycle._initial(plan, "retire", store, checkpoint=path),
        phase="complete",
        active_dependencies_sha256="cd" * 32,
    )
    sync = os.fsync

    def interrupted(fd):
        if os.path.samestat(os.fstat(fd), tmp_path.stat()):
            raise OSError("unsynced retirement")
        sync(fd)

    def replace(fd):
        sync(fd)
        other = tmp_path / "replacement"
        other.write_bytes(path.read_bytes())
        other.chmod(0o600)
        other.replace(path)

    def read():
        return lifecycle.completed_retirement(
            plan, path, operator_secret=secret, store=store
        )

    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # A lost directory sync leaves a readable, authenticated receipt.
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", interrupted)
            with pytest.raises(OSError, match="unsynced retirement"):
                lifecycle._save(
                    path,
                    directory,
                    state,
                    secret,
                    lifecycle._generation(path, directory),
                )
        assert path.exists()
        if fault == "publishing":
            with pytest.raises(BlockingIOError):
                read()
    finally:
        os.close(directory)
    with monkeypatch.context() as patch:
        if fault == "sync":
            patch.setattr(os, "fsync", interrupted)
            with pytest.raises(OSError, match="unsynced retirement"):
                read()
        elif fault == "replace":
            patch.setattr(os, "fsync", replace)
            with pytest.raises(ValueError, match="checkpoint changed"):
                read()
    assert read() == state["plan_sha256"]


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
    state["active_dependencies_sha256"] = "ab" * 32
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


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
@pytest.mark.parametrize("relational", [False, True], ids=["document", "column"])
def test_offline_fleet_rollout_and_reclaim(tmp_path, monkeypatch, relational):
    import antfly_embedded as af
    import managed_fleet
    import managed_lifecycle
    from recovery import lifecycle

    # Reuse the released writer digests, schema and principal bindings from
    # embedded qualification. Keep the original fixture outside the rollout.
    monkeypatch.syspath_prepend(
        Path(__file__).resolve().parents[1] / "py/packages/embedded/tests"
    )
    from test_protected_tables import (
        _column_schemas,
        _proof,
        released_column_export,
        released_field_export,
    )

    def private(name, data):
        path = tmp_path / name
        with path.open("xb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(data)
        return path

    control = private("control", secrets.token_bytes(32))
    for role in ("file", "field", "directory"):
        private(
            role,
            json.dumps(
                dict(
                    active="old",
                    keys=[
                        dict(id=key, key=secrets.token_hex(32))
                        for key in ("old", "new")
                    ],
                )
            ).encode(),
        )
    options = dict(
        database="main",
        issuer="hospital",
        auth_revision=7,
        catalog_epoch=4,
        file_keyring="file",
        field_keyring="field",
    )
    private("options", json.dumps(options).encode())
    schema = dict(
        storage_mode="protected_document",
        managed_encryption=dict(
            field="notes", read_role="r", write_role="w", decrypt_role="d"
        ),
    )
    rows = []
    for i in range(2):
        directory = tmp_path / f"db{i}"
        operator = private(f"secret{i}", secrets.token_bytes(32))
        with af.open(
            directory,
            storage=af.Storage.DIRECTORY,
            directory_owner=f"node{i}",
            directory_keyring=tmp_path / "directory",
        ) as db:
            db.create_table("ordinary", {})
        if i == 0:
            source = tmp_path / "source0.aflite"
            with af.create(source, storage=af.Storage.LITE) as writer:
                writer.batch_json(
                    {
                        "inserts": {
                            str(n): {"notes": "private", "n": n} for n in range(5)
                        }
                    }
                )
            digest = hashlib.sha256(source.read_bytes()).hexdigest()
        elif relational:
            source, digest = released_column_export(tmp_path)
            _, roles, schema = _column_schemas()
        else:
            fixture, digest = released_field_export()
            source = private("released.afb", fixture.read_bytes())
            roles = ["r", "w", "d"]
        plan = dict(
            operation="migrate",
            table="docs",
            schema=schema,
            source=str(source),
            source_sha256=digest,
        )
        private(f"migrate{i}", json.dumps(plan).encode())
        rows.append(
            dict(
                directory=directory.name,
                operator_secret=operator.name,
                directory_owner=f"node{i}",
                directory_keyring="directory",
                options="options",
            )
        )

    def campaign(name, *, run=None):
        run = run or name
        state = tmp_path / (run + "-state")
        state.mkdir(mode=0o700)
        manifest = private(
            run + ".json",
            json.dumps(
                dict(
                    version=1,
                    members=[
                        dict(row, plan=f"{name}{i}") for i, row in enumerate(rows)
                    ],
                )
            ).encode(),
        )

        def step(*flags, interrupt=None):
            args = [
                "--plan",
                str(manifest),
                "--state-dir",
                str(state),
                "--operator-secret-file",
                str(control),
                *flags,
            ]
            if interrupt:
                return _run_managed_cli(args, stop=interrupt, fleet=True)
            return managed_fleet.run(args)

        return step, state

    def retry_receipt(step, state, phase="complete", *flags):
        # A retry still cold-opens the roster, but must work without another
        # publication and must preserve all previously pinned file identities.
        paths = [state / "fleet.json", *(state / "members").glob("*.json")]
        original = [path.stat() for path in paths]
        with monkeypatch.context() as patch:
            patch.setattr(lifecycle, "_save", Mock(side_effect=OSError("no space")))
            receipt = step(*flags)
            checked = step("--verify-phase", phase)
            assert checked["verified_members"] == checked["count"] == len(rows)
            assert checked["phase"] == phase
            assert all(
                target["progress"]["phase"] == phase for target in checked["targets"]
            )
        assert receipt["phase"] == phase
        if phase == "cancelled":
            assert "step" not in receipt
        else:
            assert receipt["step"] is None
        for path, info in zip(paths, original, strict=True):
            assert os.path.samestat(info, path.stat())

    migrate, state = campaign("migrate")
    assert migrate("--dry-run")["count"] == 2 and not list(state.iterdir())
    later = source
    original = later.read_bytes()
    later.write_bytes(original[:-1])
    for flags in (("--dry-run",), ()):
        with pytest.raises(ValueError, match="fleet migration source changed"):
            migrate(*flags)
        assert not list(state.iterdir())
    later.write_bytes(original)
    save = lifecycle._save

    def lost_intent(path, directory, progress, secret, prior, *guards):
        generation = save(path, directory, progress, secret, prior, *guards)
        if progress["operation"] == "migrate" and progress["phase"] == "planned":
            raise OSError("lost member intent reply")
        return generation

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", lost_intent)
        with pytest.raises(OSError, match="lost member intent reply"):
            migrate()
    # A planned receipt alone cannot substitute for a verified native copy.
    first_source = tmp_path / "source0.aflite"
    first_bytes = first_source.read_bytes()
    first_source.unlink()
    pending = migrate("--dry-run")
    assert pending["targets"][0]["requires_native_stage_check"] is True
    approval = private("retry.json", json.dumps(pending).encode())
    with pytest.raises(FileNotFoundError):
        migrate("--expect-progress", str(approval))
    assert migrate("--dry-run") == pending
    first_source.write_bytes(first_bytes)
    with pytest.raises(ValueError, match="differs from approved preview"):
        migrate("--expect-progress", str(approval))

    def lost_native_reply(path, directory, progress, secret, prior, *guards):
        if progress["operation"] == "migrate" and progress["phase"] == "staged":
            raise OSError("lost native reply")
        return save(path, directory, progress, secret, prior, *guards)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", lost_native_reply)
        with pytest.raises(OSError, match="lost native reply"):
            migrate()
    first_source.unlink()
    pending = migrate("--dry-run")
    assert pending["targets"][0]["progress"]["phase"] == "planned"
    assert pending["targets"][0]["requires_native_stage_check"] is True
    assert "requires_native_stage_check" not in pending["targets"][1]
    later.write_bytes(original[:-1])
    for flags in (("--dry-run",), ()):
        with pytest.raises(ValueError, match="fleet migration source changed"):
            migrate(*flags)
    later.write_bytes(original)
    assert json.loads(approval.read_bytes()) == pending

    def lost_stage(path, directory, progress, secret, prior, *guards):
        if progress["operation"] == "fleet" and progress["phase"] == "running":
            raise OSError("lost staging reply")
        return save(path, directory, progress, secret, prior, *guards)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", lost_stage)
        with pytest.raises(OSError, match="lost staging reply"):
            migrate("--expect-progress", str(approval))
    # The fleet still says planned. Only the first source is dispensable.
    later.write_bytes(original[:-1])
    for flags in (("--dry-run",), ()):
        with pytest.raises(ValueError, match="fleet migration source changed"):
            migrate(*flags)
    later.write_bytes(original)
    preview = migrate("--dry-run")
    assert preview["phase"] == "planned"
    first_stage = preview["targets"][0]["progress"]
    assert first_stage["phase"] == "staged" and first_stage["rows"] == 5
    assert preview["targets"][1]["progress"] is None
    with pytest.raises(ValueError, match="cannot skip a migration"):
        migrate("--dry-run", "--cancel")
    reconciled = migrate()
    assert reconciled["cursor"] == 0
    assert reconciled["pending_file_sha256"] == first_stage["staged_file_sha256"]
    resumed = migrate()
    assert resumed["cursor"] == 1
    assert resumed["step"]["file_id"] == first_stage["file_id"]
    assert resumed["step"]["staged_file_sha256"] == first_stage["staged_file_sha256"]
    first = state / "members" / "0.json"
    saved = first.read_bytes()
    first.unlink()
    with pytest.raises(ValueError, match="missing published fleet member"):
        migrate()
    assert not (state / "members" / "1.json").exists()
    private(first, saved)
    later.write_bytes(original[:-1])
    with pytest.raises(ValueError, match="fleet migration source changed"):
        migrate("--dry-run")
    stop = migrate("--dry-run", "--cancel")
    assert stop["cursor"] == 1 and stop["targets"][1]["progress"] is None
    assert not (state / "members" / "1.json").exists()
    later.write_bytes(original)
    assert migrate("--dry-run")["cursor"] == 1
    pending = migrate()
    if relational:
        for copied in range(256, 1025, 256):
            assert pending["pending_copying"] is True
            assert pending["pending_rows"] == copied
            assert pending["step"]["phase"] == "copying"
            pending = migrate()
    staged = pending["step"]
    assert pending["pending_file_sha256"] == staged["staged_file_sha256"]
    assert pending["pending_table_id"] == staged["table_id"]
    assert pending["pending_stage_id"] == staged["stage_id"]
    assert staged["phase"] == "staged"
    assert staged["rows"] == (1025 if relational else 1)
    later.unlink()
    assert migrate("--dry-run")["targets"][1]["progress"]["phase"] == "staged"
    # A lost reply after publication must reconcile the staged identity
    # without the plaintext export or a second import.
    save = lifecycle._save

    def lose_publication(path, directory, progress, secret, prior, *guards):
        if progress["operation"] == "migrate" and progress["phase"] == "complete":
            raise OSError("lost publication")
        return save(path, directory, progress, secret, prior, *guards)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", lose_publication)
        with pytest.raises(OSError, match="lost publication"):
            migrate()
    assert migrate()["phase"] == "verifying"
    assert migrate()["phase"] == "complete"
    retry_receipt(migrate, state)
    for i in range(2):
        published = json.loads((state / "members" / f"{i}.json").read_bytes())
        for name in ("cancel", "rotate"):
            plan = dict(
                rotation(),
                operation_id=secrets.token_hex(16),
                max_rows=128 if i else 2,
                expected_file_id=published["file_id"],
            )
            private(f"{name}{i}", json.dumps(plan).encode())

    for i in range(len(rows)):
        private(f"stop{i}", (tmp_path / f"cancel{i}").read_bytes())
    stop, stopped_state = campaign("stop")
    assert stop("--cancel")["phase"] == "cancelled"
    assert stop()["cancelled_member"] is False
    assert not list((stopped_state / "members").iterdir())
    private(stopped_state / "members" / "0.json", b"unexpected")
    with pytest.raises(ValueError, match="unexpected cancelled fleet member"):
        stop()

    cancel, cancelled_state = campaign("cancel")
    assert cancel()["step"]["phase"] == "copying"
    later_receipt = private(cancelled_state / "members/1.json", b"unexpected")
    with pytest.raises(ValueError, match="unexpected cancelled fleet member"):
        cancel("--cancel")
    later_receipt.unlink()
    # Lose the fleet acknowledgement after the native reservation was
    # removed and the active member durably published its cancellation.
    approval = private(
        "cancel-preview", json.dumps(cancel("--dry-run", "--cancel")).encode()
    )
    guarded = ("--cancel", "--expect-progress", str(approval))
    coordinator = cancelled_state / "fleet.json"
    previous = coordinator.read_bytes()
    cancel(*guarded, interrupt="cancelled")
    assert coordinator.read_bytes() == previous
    preview = cancel("--dry-run", "--cancel")
    assert preview["targets"][0]["progress"]["phase"] == "cancelled"
    assert preview["targets"][1]["progress"] is None
    with pytest.raises(ValueError, match="differs from approved preview"):
        cancel(*guarded)
    approval.write_text(json.dumps(preview))
    assert cancel(*guarded)["phase"] == "cancelled"
    assert cancel("--verify-phase", "cancelled")["verified_members"] == 1
    assert cancel()["phase"] == "cancelled"
    receipt = cancelled_state / "members" / "0.json"
    saved = receipt.read_bytes()
    receipt.unlink()
    with pytest.raises(ValueError, match="unexpected fleet member"):
        cancel()
    private(receipt, saved)
    assert cancel()["phase"] == "cancelled"
    rotate, state = campaign("rotate")
    save = lifecycle._save

    def replace_peer_plan(path, directory, progress, secret, prior, *guards):
        result = save(path, directory, progress, secret, prior, *guards)
        if progress["operation"] == "rotate" and progress["phase"] == "planned":
            peer_plan = tmp_path / "rotate1"
            private("replacement-plan", peer_plan.read_bytes()).replace(peer_plan)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", replace_peer_plan)
        with pytest.raises(ValueError, match="fleet authority changed"):
            rotate()
    assert json.loads((state / "members/0.json").read_bytes())["phase"] == "planned"
    # Closing the embedded handle after a page cannot silently rebase the
    # coordinator on a different copy of the just-published receipt.
    step = managed_fleet.Member.step

    def replace_completed_page(member, **kwargs):
        result = step(member, **kwargs)
        assert result["rows"] == 2
        private("copied-page", member.checkpoint.read_bytes()).replace(
            member.checkpoint
        )
        return result

    with monkeypatch.context() as patch:
        patch.setattr(managed_fleet.Member, "step", replace_completed_page)
        with pytest.raises(ValueError, match="fleet member checkpoint changed"):
            rotate()
    preview = rotate("--dry-run")
    assert preview["phase"] == "planned"
    candidate = preview["targets"][0]["progress"]["file_id"]
    assert preview["targets"][0]["progress"] == {
        "phase": "copying",
        "rows": 2,
        "file_id": candidate,
    }
    resumed = rotate()
    assert resumed["step"]["rows"] == 4
    assert resumed["pending_file_id"] == resumed["step"]["file_id"] == candidate
    first = state / "members" / "0.json"
    saved = first.read_bytes()
    first.unlink()
    with pytest.raises(ValueError, match="missing in-progress"):
        rotate("--cancel")
    private(first, saved)
    saved = (tmp_path / "rotate1").read_bytes()
    (tmp_path / "rotate1").write_bytes(saved + b" ")
    with pytest.raises(ValueError, match="plan changed"):
        rotate()
    (tmp_path / "rotate1").write_bytes(saved)
    assert rotate()["cursor"] == 1
    # Do not stop successfully if an earlier published rotation lost its receipt.
    published = first.read_bytes()
    first.unlink()
    with pytest.raises(ValueError, match="unexpected fleet member"):
        rotate("--cancel")
    private(first, published)
    for _ in range(16):
        progress = rotate()
        if progress["phase"] == "verifying":
            break
    assert progress["phase"] == "verifying"
    # The last publication must still refer to the cursor read before the
    # cold roster checks. Replacing even identical bytes requires a retry.
    fleet_cursor = state / "fleet.json"
    verified = fleet_cursor.read_bytes()

    def swap_before_stage(path, directory, progress, secret, prior, *guards):
        assert path == fleet_cursor
        private("replaced-cursor", verified).replace(path)
        return save(path, directory, progress, secret, prior, *guards)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", swap_before_stage)
        with pytest.raises(ValueError, match="checkpoint changed during staging"):
            rotate()
    assert fleet_cursor.read_bytes() == verified
    assert rotate()["phase"] == "complete"
    retry_receipt(rotate, state)

    @contextmanager
    def member_table(i):
        row = rows[i]
        secret = (tmp_path / row["operator_secret"]).read_bytes()
        with af.open(
            tmp_path / row["directory"],
            storage=af.Storage.DIRECTORY,
            directory_owner=row["directory_owner"],
            directory_keyring=tmp_path / "directory",
        ) as db:
            db.configure_protected_tables(
                dict(
                    options,
                    file_keyring=str(tmp_path / "file"),
                    field_keyring=str(tmp_path / "field"),
                ),
                signing_secret=secret,
            )
            yield db.protected_table("docs"), secret

    def inspect_member(i, *reclaims):
        row = rows[i]
        args = [
            "--directory",
            str(tmp_path / row["directory"]),
            "--directory-owner",
            row["directory_owner"],
            "--directory-keyring",
            str(tmp_path / "directory"),
            "--operator-secret-file",
            str(tmp_path / row["operator_secret"]),
            "--options",
            str(tmp_path / "options"),
            "inspect",
            "--ordinary-table",
            "ordinary",
        ]
        for name, receipts in reclaims:
            args.extend(
                [
                    "--reclaimed",
                    str(tmp_path / f"{name}{i}"),
                    str(receipts / "members" / f"{i}.json"),
                ]
            )
        return managed_lifecycle.run(args)["tables"]["docs"]

    def predecessor_plans(i, file_id, version, digest, *, suffix=""):
        for kind in ("recover", "retire"):
            plan = dict(
                operation=kind,
                table="docs",
                expected_file_id=file_id,
                version=version,
                envelope_sha256=digest,
            )
            private(f"{kind}{suffix}{i}", json.dumps(plan).encode())

    for i in range(len(rows)):
        current = json.loads((state / "members" / f"{i}.json").read_bytes())
        assert current["rows"] == (5 if i == 0 else staged["rows"])
        with member_table(i) as (table, _):
            history = table.policy()["retired_generations"]["files"]
            retired = next(item for item in history if item["version"] is None)
            digest = retired["keys"]["file_envelope_sha256"]
            digest = (
                digest.encode() if isinstance(digest, str) else bytes(digest)
            ).hex()
        inspected = inspect_member(i)
        predecessor = next(
            item for item in inspected["retired"] if item["version"] is None
        )
        assert (
            predecessor["file_id"]
            != current["file_id"]
            == inspected["active"]["file_id"]
        )
        prior = predecessor["key_dependencies"]
        active = inspected["active"]["key_dependencies"]
        assert prior["kind"] == ("relational" if i and relational else "document")
        assert prior["primary_binding"] == active["primary_binding"]
        for role in ("file", "field"):
            assert prior[role]["key_reference"] == "old"
            assert active[role]["key_reference"] == "new"
            assert prior[role]["member"] != active[role]["member"]
        predecessor_plans(i, current["file_id"], None, digest)
    recover, recover_state = campaign("recover")
    assert recover()["cursor"] == 1
    assert recover()["phase"] == "verifying"
    assert recover()["phase"] == "complete"
    retry_receipt(recover, recover_state)
    # Stop after a cold check of both real retired files. A terminal
    # cancellation keeps each file readable for a separately approved run.
    stop, paused = campaign("retire", run="preserve")
    assert stop()["cursor"] == 1
    assert stop()["phase"] == "verifying"
    assert stop()["phase"] == "verified"
    for phase in ("cancelling", "cancelled"):
        preview = stop("--dry-run", "--cancel")
        approval = private(f"stop-{phase}", json.dumps(preview).encode())
        result = stop("--cancel", "--expect-progress", str(approval))
        assert result["phase"] == phase
        with pytest.raises(ValueError, match="cancel"):
            stop("--reclaim")
    retry_receipt(stop, paused, "cancelled", "--cancel")
    assert recover("--verify-phase", "complete")["verified_members"] == 2
    retire, state = campaign("retire")
    assert retire()["cursor"] == 1
    with pytest.raises(ValueError, match="verify all"):
        retire("--reclaim")
    assert retire()["phase"] == "verifying"
    # A verification pass must never rewrite a peer receipt or accept an
    # equivalent replacement between the native check and roster capture.
    peer = state / "members" / "1.json"
    step = managed_fleet.Member.step

    def swap_verified(member, **kwargs):
        receipt = step(member, **kwargs)
        if kwargs.get("verify_phase") == "verified" and member.checkpoint == peer:
            private("other-receipt", peer.read_bytes()).replace(peer)
        return receipt

    with monkeypatch.context() as patch:
        patch.setattr(managed_fleet.Member, "step", swap_verified)
        with pytest.raises(ValueError, match="fleet verification failed"):
            retire()
    generation = peer.stat()
    assert retire()["phase"] == "verified"
    assert os.path.samestat(generation, peer.stat())
    retry_receipt(retire, state, "verified")
    approval = private("retire-preview", json.dumps(retire("--dry-run")).encode())
    with pytest.raises(ValueError, match="differs from approved preview"):
        retire("--reclaim", "--expect-progress", str(approval))
    assert retire("--dry-run")["phase"] == "verified"
    # No earlier store can be reclaimed if another member loses its receipt.
    peer = state / "members" / "1.json"
    saved = peer.read_bytes()
    peer.unlink()
    with pytest.raises(ValueError, match="unexpected fleet member"):
        retire("--reclaim")
    private(peer, saved)
    assert recover()["phase"] == "complete"
    save = lifecycle._save

    # Replace the active receipt while the fleet's intent file is syncing.
    # The final admission check must prevent even the coordinator rename.
    current = state / "members/0.json"
    sync = os.fsync

    def replace_target(fd):
        sync(fd)
        if any(state.glob(".lifecycle-*")):
            private("target-copy", current.read_bytes()).replace(current)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", replace_target)
        with pytest.raises(ValueError, match="fleet member checkpoint changed"):
            retire("--reclaim")
    assert retire("--dry-run")["phase"] == "verified"
    assert json.loads(current.read_bytes())["phase"] == "verified"
    assert recover()["phase"] == "complete"

    # Neither a durable fleet intent nor a durable member intent permits
    # removal if another store's verification is no longer current.
    for operation in ("fleet", "retire"):

        def replace_peer(path, directory, progress, secret, prior, *guards):
            result = save(path, directory, progress, secret, prior, *guards)
            if progress["operation"] == operation and progress["phase"] == "reclaiming":
                replacement = private("replacement", peer.read_bytes())
                replacement.replace(peer)
            return result

        with monkeypatch.context() as patch:
            patch.setattr(lifecycle, "_save", replace_peer)
            with pytest.raises(ValueError, match="fleet member checkpoint changed"):
                retire("--reclaim")
        assert recover()["phase"] == "complete"

    # Resume must bind the receipt checked by the coordinator to the
    # exact checkpoint loaded under the member lock.
    def swap_before_resume(member, **kwargs):
        if kwargs.get("reclaim"):
            private("resume-copy", current.read_bytes()).replace(current)
        return step(member, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(managed_fleet.Member, "step", swap_before_resume)
        with pytest.raises(ValueError, match="checkpoint changed before resume"):
            retire("--reclaim")
    assert recover()["phase"] == "complete"

    def lost_reply(path, directory, progress, secret, prior, *guards):
        if progress["operation"] == "fleet" and progress["cursor"] == 1:
            raise OSError("lost fleet reply")
        return save(path, directory, progress, secret, prior, *guards)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", lost_reply)
        with pytest.raises(OSError, match="lost fleet reply"):
            retire("--reclaim")
    for flags in ((), ("--dry-run",)):
        with pytest.raises(ValueError, match="explicit fleet reclaim"):
            retire(*flags)
    preview = retire("--dry-run", "--reclaim")
    assert preview["phase"] == "reclaiming" and preview["cursor"] == 0
    assert preview["targets"][0]["progress"]["phase"] == "complete"
    assert preview["targets"][1]["progress"]["phase"] == "verified"
    assert preview["requested_action"] == "reclaim"
    # An interrupted reclaim can advance the phase of the current receipt.
    # Neither that member nor an untouched peer may change its dependency
    # report under the previously verified coordinator decision.
    for index, path in enumerate((current, peer)):
        original = path.read_bytes()
        changed = json.loads(original)
        del changed["tag"]
        changed["active_dependencies_sha256"] = "ff" * 32
        path.write_bytes(
            lifecycle._checkpoint_bytes(
                changed, (tmp_path / f"secret{index}").read_bytes()
            )
        )
        with monkeypatch.context() as patch:
            patch.setattr(
                managed_fleet.Member,
                "step",
                Mock(side_effect=AssertionError("unexpected store open")),
            )
            for flags in (("--dry-run", "--reclaim"), ("--reclaim",)):
                with pytest.raises(
                    ValueError, match="published fleet member receipts changed"
                ):
                    retire(*flags)
        path.write_bytes(original)
    approval.write_text(json.dumps(preview))
    assert retire("--reclaim", "--expect-progress", str(approval))["cursor"] == 1
    assert retire("--reclaim")["phase"] == "confirming"
    assert retire("--reclaim")["phase"] == "complete"
    retry_receipt(retire, state, "complete", "--reclaim")
    assert retire()["phase"] == "complete"
    with pytest.raises(ValueError, match="missing predecessor"):
        recover()

    def keep_only(key_id):
        # The independent directory key remains necessary for the catalog.
        for role in ("file", "field"):
            path = tmp_path / role
            keys = json.loads(path.read_bytes())["keys"]
            (key,) = (item for item in keys if item["id"] == key_id)
            path.write_text(json.dumps(dict(active=key_id, keys=[key])))

    rotation_receipt = ("retire", state)
    keep_only("new")
    for i in range(len(rows)):
        inspect_member(i, rotation_receipt)

    # Rewrap the two independent envelopes on the same file ID. Lose
    # publication after the native commit and recover without replaying it.
    from antfly_embedded._protected import ProtectedTable

    for scope in ("field", "file"):
        ring = tmp_path / scope
        data = json.loads(ring.read_bytes())
        data["keys"].append(dict(id="next", key=secrets.token_hex(32)))
        ring.write_text(json.dumps(data))
        campaign_name = f"rewrap-{scope}"
        for i in range(len(rows)):
            with member_table(i) as (table, token):
                plan = rewrap_plan(table, token, scope, "next")
                private(f"{campaign_name}{i}", json.dumps(plan).encode())
        rewrap, wrap_state = campaign(campaign_name)
        assert rewrap("--dry-run")["kind"] == "rewrap"
        if scope == "field":
            with pytest.raises(ValueError, match="invalid fleet action"):
                rewrap("--cancel")

        def lost_rewrap(path, directory, progress, secret, prior, *guards):
            if progress["operation"] == "rewrap" and progress["phase"] == "complete":
                raise OSError("lost rewrap reply")
            return save(path, directory, progress, secret, prior, *guards)

        with monkeypatch.context() as patch:
            patch.setattr(lifecycle, "_save", lost_rewrap)
            with pytest.raises(OSError, match="lost rewrap reply"):
                rewrap()
        lost = rewrap("--dry-run")["targets"][0]["progress"]
        assert lost["phase"] == ("staged" if scope == "file" else "planned")
        if scope == "file":
            first = json.loads((tmp_path / "rewrap-file0").read_bytes())
            assert lost["successor"]["version"] != first["version"]
        with monkeypatch.context() as patch:
            patch.setattr(
                ProtectedTable,
                "rewrap_key",
                Mock(side_effect=AssertionError("replayed publication")),
            )
            assert rewrap()["cursor"] == 1
        assert rewrap()["phase"] == "verifying"
        assert rewrap()["phase"] == "complete"
        retry_receipt(rewrap, wrap_state)

    # A file rewrap preserves the file ID. Bind the second retirement to
    # the predecessor version and envelope approved before the lost reply.
    for i in range(len(rows)):
        source = json.loads((tmp_path / f"rewrap-file{i}").read_bytes())
        inventory = inspect_member(i, rotation_receipt)
        active = inventory["active"]
        (prior,) = (
            item
            for item in inventory["retired"]
            if item["version"] == source["version"]
        )
        assert prior["presence"] == "file"
        assert prior["version"] is not None and prior["version"] != inventory["version"]
        assert prior["file_id"] == active["file_id"] == source["expected_file_id"]
        assert prior["envelope_sha256"] == source["file_envelope_sha256"]
        assert prior["key_dependencies"]["file"]["key_reference"] == "new"
        assert prior["key_dependencies"]["field"]["key_reference"] == "next"
        predecessor_plans(
            i,
            source["expected_file_id"],
            source["version"],
            source["file_envelope_sha256"],
            suffix="-rewrap",
        )

    check, checked = campaign("recover-rewrap")
    assert check()["cursor"] == 1
    assert check()["phase"] == "verifying"
    assert check()["phase"] == "complete"
    retry_receipt(check, checked)
    reclaim, receipts = campaign("retire-rewrap")
    assert reclaim()["cursor"] == 1
    assert reclaim()["phase"] == "verifying"
    assert reclaim()["phase"] == "verified"
    retry_receipt(reclaim, receipts, "verified")
    assert reclaim("--reclaim")["cursor"] == 1
    remaining = inspect_member(1, rotation_receipt)
    assert any(
        row["presence"] == "file" and row["file_wrapping_key_id"] == "new"
        for row in remaining["retired"]
    )
    assert reclaim("--reclaim")["phase"] == "confirming"
    assert reclaim()["phase"] == "complete"
    retry_receipt(reclaim, receipts)
    assert rewrap("--verify-phase", "complete")["verified_members"] == 2
    with pytest.raises(ValueError, match="missing predecessor"):
        check()

    rewrap_receipt = ("retire-rewrap", receipts)
    keep_only("next")
    for i in range(len(rows)):
        # A single receipt cannot explain both missing generations.
        for receipt in (rotation_receipt, rewrap_receipt):
            with pytest.raises(ValueError, match="unverified missing predecessor"):
                inspect_member(i, receipt)
        inventory = inspect_member(i, rotation_receipt, rewrap_receipt)
        retired = [row for row in inventory["retired"] if row["role"] == "retired"]
        assert len(retired) == 2 and all(
            row["presence"] == "missing" for row in retired
        )
        assert {row["reclaim_plan_sha256"] for row in retired} == {
            canonical_json_sha256(json.loads((tmp_path / f"{name}{i}").read_bytes()))
            for name in ("retire", "retire-rewrap")
        }
        dependencies = inventory["active"]["key_dependencies"]
        for role in ("file", "field"):
            assert dependencies[role]["key_reference"] == "next"

    def check_reads(i, table, secret):
        read_role, _, decrypt_role = roles if i else ["r", "w", "d"]
        column = i == 1 and relational
        policy = table.policy()["policy"]

        def grants():
            return (
                _proof(secret, policy, [read_role], "read", relational=column),
                _proof(
                    secret, policy, [read_role, decrypt_role], "read", relational=column
                ),
            )

        if i == 0:
            read, decrypt = grants()
            for index in range(5):
                assert table.get(read, str(index)) == ({"n": index}, None)
                assert table.get(decrypt, str(index), decrypt=True) == (
                    {"n": index, "notes": "private"},
                    None,
                )
        elif column:
            for index in range(1025):
                if index % 128 == 0:
                    read, decrypt = grants()
                key = f"row-{index:05d}"
                value = (
                    b"binary-private-legacy-\x00\xff"
                    + index.to_bytes(4, "little")
                    + b"x" * 1024
                )
                assert table.get(read, key) == ({"visits": index}, None)
                assert table.get(decrypt, key, decrypt=True) == (
                    {"visits": index},
                    value,
                )
        else:
            read, decrypt = grants()
            assert table.get(read, "a") == ({"count": 1}, None)
            assert table.get(decrypt, "a", decrypt=True) == (
                {"count": 1, "notes": "released-test-value"},
                None,
            )

    for i in range(len(rows)):
        with member_table(i) as (table, secret):
            check_reads(i, table, secret)


def mock_fleet(tmp_path):
    import managed_fleet

    secret = tmp_path / "secret"
    secret.write_bytes(secrets.token_bytes(32))
    secret.chmod(0o600)
    for name in ("left", "right"):
        (tmp_path / name / "embedded").mkdir(parents=True)
    (tmp_path / "ring").write_text("{}")
    (tmp_path / "options").write_text(
        json.dumps(dict(file_keyring="ring", field_keyring="ring"))
    )
    (tmp_path / "rotate").write_text(json.dumps(rotation()))
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    plan = tmp_path / "fleet"
    rows = [
        dict(directory=name, plan="rotate", operator_secret="secret", options="options")
        for name in ("left", "right")
    ]

    def call(*flags, before_reclaim=None):
        plan.write_text(json.dumps(dict(version=1, members=rows)))
        return managed_fleet.run(
            [
                "--plan",
                str(plan),
                "--operator-secret-file",
                str(secret),
                "--state-dir",
                str(state),
                *flags,
            ],
            before_reclaim=before_reclaim,
        )

    return call, rows, state


def test_fleet_rotation_keeps_cutover_source_until_verified(tmp_path, monkeypatch):
    from contextlib import contextmanager

    call, _, state = mock_fleet(tmp_path)
    plan = rotation()
    stores = {}
    source = "cd" * 16
    successor = "ab" * 16
    for name in ("left", "right"):
        db = Mock()
        stores[name] = db
        table = db.protected_table.return_value
        files = tmp_path / name / "embedded/tables"
        files.mkdir()
        (files / f"4-{source}.aflite").write_bytes(b"source")
        (files / f"4-{successor}.aflite").write_bytes(b"new")
        table.key_dependencies.return_value = dict(
            file_id=successor, file_wrapping_key_id="new", field_wrapping_key_id="new"
        )
        # File rewrap keeps the same file ID. Its older reclaimed version
        # cannot substitute for the physically retained rotation source.
        history = [rotation_source(plan), rotation_source(plan, source)]
        table.policy.return_value = dict(
            policy=dict(table_id=4),
            field_rekey=rotation_job(plan, successor, rows=2),
            retired_generations=dict(files=history),
        )
        table.file_inventory.return_value = dict(
            table_id=4,
            file_generations=[
                dict(role="active", version=successor, presence="file"),
                dict(role="retired", version=None, presence="missing"),
                dict(role="retired", version=source, presence="file"),
            ],
        )

        def turn(*, table=table, **kwargs):
            job = table.policy.return_value["field_rekey"]
            if kwargs["stage_only"]:
                job["rows_copied"] = None
                return dict(
                    file_id=plan["expected_file_id"],
                    staged_file_id=successor,
                    rows_copied=2,
                    complete=False,
                    cancelled=False,
                )
            assert kwargs["verified_successor"] == dict(
                file_id=successor, rows_copied=2
            )
            job["rows_copied"] = 2
            return dict(
                file_id=successor, rows_copied=2, complete=True, cancelled=False
            )

        table.rekey_field.side_effect = turn

    target = tmp_path / f"left/embedded/tables/4-{source}.aflite"
    left = stores["left"].protected_table.return_value
    retained = left.file_inventory.return_value["file_generations"][-1]
    replace_on_close = "left"

    @contextmanager
    def opened(root, **kwargs):
        yield stores[root.name]
        if root.name == replace_on_close:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    af.open.side_effect = opened
    control = state / "fleet.json"
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call()
    assert json.loads((state / "members/0.json").read_bytes())["phase"] == "complete"
    planned = control.read_bytes()
    assert json.loads(planned)["phase"] == "planned"
    replace_on_close = None
    # A member receipt may be durable even though the coordinator has
    # never acknowledged it. The resumed step must still retain its source.
    target.unlink()
    retained["presence"] = "missing"
    with pytest.raises(ValueError, match="rotation predecessor"):
        call()
    assert control.read_bytes() == planned
    target.write_bytes(b"source")
    retained["presence"] = "file"
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    verifying = control.read_bytes()
    replace_on_close = "right"
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call()
    assert control.read_bytes() == verifying
    replace_on_close = None
    assert call()["phase"] == "complete"
    # Once the fleet has completed, the independently verified source
    # may have been reclaimed. Reporting completion must stay idempotent.
    completed = control.read_bytes()
    target.unlink()
    retained["presence"] = "missing"
    # A later cancelled file rewrap can append a signed candidate without
    # changing the predecessor of this completed rotation.
    cancelled = "ce" * 16
    left.policy.return_value["retired_generations"]["files"].append(
        dict(
            version=bytes.fromhex(cancelled),
            keys=dict(file_id=bytes.fromhex(successor), file_envelope_sha256=None),
            cancelled_rewrap=True,
        )
    )
    left.file_inventory.return_value["file_generations"].append(
        dict(role="cancelled", version=cancelled, presence="missing")
    )
    assert call("--verify-phase", "complete")["verified_members"] == 2
    assert call()["phase"] == "complete"
    assert control.read_bytes() == completed
    for db in stores.values():
        assert db.protected_table.return_value.rekey_field.call_count == 2


def published_receipts(state, count):
    receipts = []
    for index in range(count):
        record = json.loads((state / "members" / f"{index}.json").read_bytes())
        del record["tag"]
        receipts.append(record)
    return canonical_json_sha256(receipts)


def fleet_receipt(root, store, path, **progress):
    from recovery import lifecycle, managed

    identity = managed.store_identity(root / store, None)
    state = lifecycle._initial(rotation(), "rotate", identity, checkpoint=path)
    if "fleet_sha256" not in progress:
        state["fleet_sha256"] = json.loads((root / "state/fleet.json").read_bytes())[
            "plan_sha256"
        ]
    state.update(progress)
    if state["phase"] in ("copying", "cancelling") and "rows" in state:
        state.setdefault("file_id", "dd" * 16)
    if state["phase"] in ("complete", "cancelled"):
        state["active_dependencies_sha256"] = "ab" * 32
    path.write_bytes(lifecycle._checkpoint_bytes(state, (root / "secret").read_bytes()))
    path.chmod(0o600)
    return state


def publish_member_receipt(member, pin, **progress):
    from recovery import lifecycle

    initial = lifecycle._initial(
        member.plan,
        member.plan["operation"],
        member.store.identity,
        checkpoint=pin.path,
    )
    receipt = dict(initial, fleet_sha256=pin.fleet_sha256)
    receipt.update(progress)
    secret = member.operator.read_bytes()
    pin.path.write_bytes(lifecycle._checkpoint_bytes(receipt, secret))
    pin.path.chmod(0o600)
    pin.generation = lifecycle.CheckpointPin(pin.path).generation
    return receipt


def copy_receipt(root, store, pin, rows):
    from recovery.lifecycle import CheckpointPin

    receipt = fleet_receipt(root, store, pin.path, phase="copying", rows=rows)
    pin.generation = CheckpointPin(pin.path).generation
    return receipt


@pytest.mark.parametrize("fault", ["missing", "ahead", "stale", "numeric"])
def test_fleet_pending_copy_requires_durable_member_progress(
    tmp_path, monkeypatch, fault
):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    control = state / "fleet.json"
    original = None

    def copy(**kwargs):
        nonlocal original
        original = control.read_bytes()
        if fault == "missing":
            return dict(phase="copying", rows=4)
        receipt = copy_receipt(tmp_path, "left", kwargs["checkpoint_pin"], 4)
        return dict(receipt, rows={"ahead": 6, "stale": 2, "numeric": 4.0}[fault])

    monkeypatch.setattr(managed_fleet.Member, "step", Mock(side_effect=copy))
    with pytest.raises(ValueError, match="publication differs from receipt"):
        call()
    assert control.read_bytes() == original
    preview = call("--dry-run")
    assert preview["phase"] == "planned"
    progress = preview["targets"][0]["progress"]
    if fault == "missing":
        assert progress is None
    else:
        assert progress == {"phase": "copying", "rows": 4, "file_id": "dd" * 16}

    # A durable member can be ahead of the coordinator after interruption.
    # Restart from the actual count, ignoring the unconfirmed reply.
    def resume(**kwargs):
        return copy_receipt(
            tmp_path, "left", kwargs["checkpoint_pin"], 2 if progress is None else 6
        )

    monkeypatch.setattr(managed_fleet.Member, "step", Mock(side_effect=resume))
    assert call()["pending_rows"] == (2 if progress is None else 6)


@pytest.mark.parametrize(
    "fault",
    [
        {"phase": "invalid"},
        {"phase": "running", "cursor": -1},
        {"phase": "running", "cursor": True},
        {"phase": "running", "cursor": 2},
        {"phase": "running", "cursor": 1},
        {"phase": "running", "cursor": 1, "receipts_sha256": "invalid"},
        {"phase": "running", "pending": True, "pending_rows": 0},
        {"phase": "running", "pending": True, "pending_rows": True},
        {"phase": "running", "pending": True, "pending_rows": 2**64},
        {"phase": "complete", "cursor": 1},
        {"phase": "verified"},
        {"phase": "reclaiming"},
        {"phase": "confirming", "cursor": 2},
        {"phase": "cancelled", "cancelled_member": 1},
        {"phase": "cancelled", "cancelled_member": False, "cursor": 2},
    ],
)
def test_fleet_rejects_inconsistent_signed_cursor(tmp_path, monkeypatch, fault):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    preview = call("--dry-run")
    progress = dict(
        version=1,
        operation="fleet",
        plan_sha256=preview["plan_sha256"],
        cursor=0,
        pending=False,
    )
    progress.update(fault)
    control = state / "fleet.json"
    signed = lifecycle._checkpoint_bytes(progress, (tmp_path / "secret").read_bytes())
    control.write_bytes(signed)
    control.chmod(0o600)
    step = Mock()
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    for flags in ((), ("--dry-run",), ("--cancel",)):
        with pytest.raises(ValueError, match="fleet checkpoint"):
            call(*flags)
    assert control.read_bytes() == signed
    step.assert_not_called()


@pytest.mark.parametrize("cancel", [False, True])
def test_fleet_rejects_rollback_before_resume_and_cancel(tmp_path, monkeypatch, cancel):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    current = state / "members/0.json"

    def copy_page(**kwargs):
        return copy_receipt(tmp_path, "left", kwargs["checkpoint_pin"], 4)

    step = Mock(side_effect=copy_page)
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    assert call()["pending_rows"] == 4
    prior = (state / "fleet.json").read_bytes()
    for progress in (
        {"phase": "planned"},
        {"phase": "copying", "rows": 2},
        {"phase": "copying", "rows": 4, "file_id": "ef" * 16},
        {"phase": "copying", "rows": 6, "file_id": "ef" * 16},
        {"phase": "cancelling", "rows": 4, "file_id": "ef" * 16},
        {"phase": "cancelled", "rows": 4, "cancelled_version": "ef" * 16},
        {"phase": "complete", "rows": 6, "file_id": "ef" * 16},
    ):
        fleet_receipt(tmp_path, "left", current, **progress)
        with pytest.raises(ValueError, match="checkpoint regressed"):
            call(*(["--cancel"] if cancel else []))
        assert (state / "fleet.json").read_bytes() == prior
    step.assert_called_once()

    # An interrupted cancellation needs explicit consent even during preview.
    fleet_receipt(tmp_path, "left", current, phase="cancelling", rows=4)
    for flags in (("--dry-run",), ()):
        with pytest.raises(ValueError, match="explicit cancellation"):
            call(*flags)
    preview = call("--dry-run", "--cancel")
    assert preview["targets"][0]["progress"]["phase"] == "cancelling"
    fleet_receipt(
        tmp_path, "left", current, phase="complete", rows=6, file_id="dd" * 16
    )
    for flags in (("--dry-run", "--cancel"), ("--cancel",)):
        with pytest.raises(ValueError, match="cannot cancel published member"):
            call(*flags)
    step.assert_called_once()
    assert (state / "fleet.json").read_bytes() == prior

    # A lost fleet reply leaves the member ahead. The coordinator can resume.
    fleet_receipt(tmp_path, "left", current, phase="copying", rows=6)

    def terminal(**kwargs):
        result = fleet_receipt(
            tmp_path,
            "left",
            current,
            rows=6,
            **(
                dict(phase="cancelled", cancelled_version="dd" * 16)
                if cancel
                else dict(phase="complete", file_id="dd" * 16)
            ),
        )
        kwargs["checkpoint_pin"].generation = managed_fleet.lifecycle.CheckpointPin(
            current
        ).generation
        return result

    step.side_effect = terminal
    resumed = call(*(["--cancel"] if cancel else []))
    assert resumed["phase"] == ("cancelled" if cancel else "running")
    assert "pending_rows" not in resumed


def mock_migration_fleet(tmp_path):
    call, _, state = mock_fleet(tmp_path)
    source = tmp_path / "source"
    source.write_bytes(b"fixture")
    plan = dict(
        operation="migrate",
        table="docs",
        schema={"storage_mode": "protected_document"},
        source=str(source),
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
    )
    (tmp_path / "rotate").write_text(json.dumps(plan))
    return call, state, source


@pytest.mark.parametrize("fault", ["rows", "file_id", "staged_file_sha256"])
def test_fleet_staging_reply_matches_durable_member(tmp_path, monkeypatch, fault):
    import managed_fleet

    call, state, _ = mock_migration_fleet(tmp_path)
    stage = dict(
        phase="staged",
        rows=5,
        file_id="ab" * 16,
        staged_file_sha256="cd" * 32,
        table_id=4,
        stage_id="af" * 16,
    )

    def stage_member(member, *, checkpoint_pin, **kwargs):
        receipt = publish_member_receipt(member, checkpoint_pin, **stage)
        receipt[fault] = 6 if fault == "rows" else "0" * len(receipt[fault])
        return receipt

    monkeypatch.setattr(managed_fleet.Member, "step", stage_member)
    with pytest.raises(ValueError, match="publication differs from receipt"):
        call()
    preview = call("--dry-run")
    assert preview["phase"] == "planned"
    assert preview["targets"][0]["progress"] == stage


@pytest.mark.parametrize("installed", [False, True], ids=["staged", "installed"])
@pytest.mark.parametrize(
    "fault", [None, "missing", "replace", "write", "move", "duplicate", "link"]
)
def test_fleet_migration_pins_the_exact_candidate_through_close(
    tmp_path, monkeypatch, installed, fault
):
    from contextlib import contextmanager

    call, state, source = mock_migration_fleet(tmp_path)
    db, af = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    tables = tmp_path / "left/embedded/tables"
    stage_id = "98" * 16
    stage = tables / (".antfly-protected-" + stage_id)
    stage.mkdir(parents=True, mode=0o700)
    candidate, other = stage / "table.aflite", tables / "4.aflite"
    if installed:
        # A prior native publish can lose its reply between rename and
        # catalog installation. The verified reservation still owns this file.
        candidate, other = other, candidate
    payload = b"verified staging bytes"
    receipt = dict(
        file_id="bc" * 16,
        rows=3,
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
    )
    db.pending_plaintext_migrations.return_value = [
        dict(
            receipt,
            table="docs",
            table_id=4,
            stage_id=stage_id,
            state="verified",
            file_sha256=hashlib.sha256(payload).hexdigest(),
        )
    ]
    _sealed_import(db, receipt)
    if fault != "missing":
        candidate.write_bytes(payload)

    @contextmanager
    def opened(directory, **kwargs):
        assert directory == tmp_path / "left"
        yield db
        if fault == "replace":
            fresh = tmp_path / "replacement"
            fresh.write_bytes(payload)
            fresh.replace(candidate)
        elif fault == "write":
            candidate.write_bytes(b"changed during close")
        elif fault == "move":
            candidate.rename(other)
        elif fault == "duplicate":
            other.write_bytes(payload)
        elif fault == "link":
            stage.rename(tmp_path / "original")
            stage.symlink_to(tmp_path / "original")

    af.open.side_effect = opened
    if fault:
        with pytest.raises(ValueError, match="migration stage"):
            call()
        assert json.loads((state / "fleet.json").read_bytes())["phase"] == "planned"
        member = json.loads((state / "members/0.json").read_bytes())
        assert member["phase"] == ("planned" if fault == "missing" else "staged")
    else:
        result = call()
        assert result["pending"] and result["step"]["phase"] == "staged"
        assert result["pending_file_sha256"] == hashlib.sha256(payload).hexdigest()
        assert result["pending_table_id"] == result["step"]["table_id"] == 4
        assert result["pending_stage_id"] == result["step"]["stage_id"] == stage_id
    db.migrate_plaintext_table.assert_called_once()


def test_fleet_migration_rechecks_a_lost_publication_before_advancing(
    tmp_path, monkeypatch
):
    from contextlib import contextmanager

    call, state, source = mock_migration_fleet(tmp_path)
    db, af = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    active = tmp_path / "left/embedded/tables/4.aflite"
    stage_id = "ac" * 16
    staged = active.parent / (".antfly-protected-" + stage_id) / "table.aflite"
    staged.parent.mkdir(parents=True, mode=0o700)
    receipt = dict(
        file_id="bc" * 16,
        rows=3,
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
    )
    db.pending_plaintext_migrations.return_value = [
        dict(
            receipt,
            table="docs",
            table_id=4,
            stage_id=stage_id,
            state="verified",
            file_sha256=hashlib.sha256(b"published").hexdigest(),
        )
    ]
    db.list_tables.return_value = []
    table = db.protected_table.return_value
    table.key_dependencies.return_value = dict(file_id=receipt["file_id"])
    table.policy.return_value = dict(policy=dict(table_id=4))
    table.file_inventory.return_value = dict(
        table_id=4,
        file_generations=[dict(role="active", presence="file", version=None)],
    )

    def migrate(*args, stage_only, **kwargs):
        assert stage_only
        db.pending_plaintext_migrations.return_value[0]["operation_id"] = kwargs[
            "operation_id"
        ]
        staged.write_bytes(b"published")
        return dict(receipt, verified=True)

    def finish(*args, publish, **kwargs):
        assert publish
        staged.rename(active)
        db.list_tables.return_value = ["docs"]
        return receipt

    @contextmanager
    def opened(directory, **kwargs):
        assert directory == tmp_path / "left"
        yield db
        if active.exists():
            active.write_bytes(b"changed after authentication")

    db.migrate_plaintext_table.side_effect = migrate
    db.finish_plaintext_migration.side_effect = finish
    af.open.side_effect = opened
    assert call()["pending"]
    before = (state / "fleet.json").read_bytes()
    with pytest.raises(ValueError, match="managed active generation changed"):
        call()
    assert (state / "fleet.json").read_bytes() == before
    assert call("--dry-run")["targets"][0]["progress"]["phase"] == "complete"
    af.open.side_effect = None
    af.open.return_value = nullcontext(db)
    active.write_bytes(b"published")
    assert call()["cursor"] == 1
    db.migrate_plaintext_table.assert_called_once()
    db.finish_plaintext_migration.assert_called_once()


def test_pending_migrations_cli_requires_the_native_stage_id(tmp_path, monkeypatch):
    import managed_lifecycle

    mock_migration_fleet(tmp_path)
    db, af = Mock(), Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    command = [
        "--directory",
        str(tmp_path / "left"),
        "--options",
        str(tmp_path / "options"),
        "--operator-secret-file",
        str(tmp_path / "secret"),
        "pending-migrations",
    ]
    job = dict(
        table="docs",
        table_id=4,
        state="copying",
        rows=0,
        file_sha256=None,
        source_sha256="ab" * 32,
        file_id="cd" * 16,
        stage_id="ef" * 16,
    )
    db.pending_plaintext_migrations.return_value = [job]
    assert managed_lifecycle.run(command) == {"pending_migrations": [job]}
    for invalid in (
        dict(table_id=1),
        dict(table_id=2**64 - 1),
        dict(file_id="00" * 16),
    ):
        db.pending_plaintext_migrations.return_value = [dict(job, **invalid)]
        with pytest.raises(ValueError):
            managed_lifecycle.run(command)
    db.pending_plaintext_migrations.return_value = [job]
    del job["stage_id"]
    with pytest.raises(ValueError, match="migration stage ID"):
        managed_lifecycle.run(command)


@pytest.mark.parametrize("phase", ["cancelling", "cancelled"])
@pytest.mark.parametrize(
    "identity,reason",
    [
        (dict(table_id=4), "invalid lifecycle checkpoint phase"),
        (dict(table_id=1, stage_id="ab" * 16), "invalid migration table ID"),
        (dict(table_id=2**64 - 1, stage_id="ab" * 16), "invalid migration table ID"),
    ],
)
def test_fleet_rejects_cancel_checkpoint_invalid_identity(
    tmp_path, monkeypatch, phase, identity, reason
):
    import managed_fleet

    call, state, _ = mock_migration_fleet(tmp_path)
    file_id = "ac" * 16

    def interrupted(member, *, checkpoint_pin, **kwargs):
        # The member signature alone cannot establish which private stage
        # must be absent before the coordinator acknowledges cleanup.
        publish_member_receipt(
            member, checkpoint_pin, phase=phase, file_id=file_id, **identity
        )
        raise OSError("lost reply")

    monkeypatch.setattr(managed_fleet.Member, "step", interrupted)
    with pytest.raises(OSError, match="lost reply"):
        call()
    previous = (state / "fleet.json").read_bytes()
    opened = Mock(side_effect=AssertionError("unexpected SDK call"))
    monkeypatch.setattr(managed_fleet.Member, "step", opened)
    with pytest.raises(ValueError, match=reason):
        call("--cancel", "--copy-file-id", file_id)
    assert (state / "fleet.json").read_bytes() == previous
    opened.assert_not_called()


def test_fleet_stop_before_first_migration_intent(tmp_path, monkeypatch):
    import managed_fleet

    call, state, source = mock_migration_fleet(tmp_path)
    step = Mock(side_effect=OSError("before first member"))
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    with pytest.raises(OSError, match="before first member"):
        call()
    source.unlink()
    assert call("--dry-run", "--cancel")["phase"] == "planned"
    result = call("--cancel")
    assert result["phase"] == "cancelled" and not result["cancelled_member"]
    assert call("--verify-phase", "cancelled")["verified_members"] == 0
    assert not list((state / "members").iterdir())
    step.assert_called_once()


@pytest.mark.parametrize("guarded", [False, True])
@pytest.mark.parametrize("fault", ["missing", "changed", "replaced_during_reopen"])
def test_fleet_migration_rechecks_source_before_next_intent(
    tmp_path, monkeypatch, guarded, fault
):
    import managed_fleet

    call, state, source = mock_migration_fleet(tmp_path)
    first = state / "members/0.json"
    second = state / "members/1.json"
    control = state / "fleet.json"
    reopened = []

    def step(member, *, checkpoint_pin=None, verify_phase=None, **kwargs):
        assert member.checkpoint == first, "opened next store with an invalid source"
        if verify_phase is not None:
            if fault == "replaced_during_reopen" and not reopened:
                replacement = tmp_path / "replacement"
                replacement.write_bytes(source.read_bytes())
                replacement.replace(source)
            reopened.append(verify_phase)
            return member.progress()
        stage = dict(
            rows=2,
            file_id="ab" * 16,
            staged_file_sha256="cd" * 32,
            table_id=4,
            stage_id="af" * 16,
        )
        if first.exists():
            return publish_member_receipt(
                member,
                checkpoint_pin,
                **stage,
                phase="complete",
                active_dependencies_sha256="ef" * 32,
            )
        return publish_member_receipt(member, checkpoint_pin, **stage, phase="staged")

    monkeypatch.setattr(managed_fleet.Member, "step", step)
    assert call()["pending"]
    assert call()["cursor"] == 1
    before = control.read_bytes(), first.read_bytes()
    approval = tmp_path / "approved"
    approval.write_text(json.dumps(call("--dry-run")))
    flags = ["--expect-progress", str(approval)] if guarded else []
    if fault == "missing":
        source.unlink()
        failure = pytest.raises(FileNotFoundError)
    elif fault == "changed":
        source.write_bytes(b"changed export")
        failure = pytest.raises(ValueError, match="fleet migration source changed")
    else:
        failure = pytest.raises(ValueError, match="fleet authority changed")
    with failure:
        call(*flags)
    assert reopened == (["complete"] if fault == "replaced_during_reopen" else [])
    assert (control.read_bytes(), first.read_bytes()) == before
    assert not second.exists()
    # Without a native reservation we must still be able to stop between members.
    assert call("--dry-run", "--cancel")["targets"][1]["progress"] is None
    assert call("--cancel")["cancelled_member"] is False
    assert not second.exists()


@pytest.mark.parametrize("race", ["lost_reply", "member_started"])
def test_fleet_stop_between_migrations(tmp_path, monkeypatch, race):
    import managed_fleet
    from recovery import lifecycle, managed

    call, state, source = mock_migration_fleet(tmp_path)
    first = state / "members/0.json"
    second = state / "members/1.json"
    control = state / "fleet.json"
    verified = []

    def step(member, *, checkpoint_pin=None, verify_phase=None, **kwargs):
        assert member.checkpoint == first
        if verify_phase is not None:
            assert verify_phase == "complete"
            verified.append(member.checkpoint)
            return member.progress()
        stage = dict(
            rows=2,
            file_id="ab" * 16,
            staged_file_sha256="cd" * 32,
            table_id=4,
            stage_id="af" * 16,
        )
        if first.exists():
            return publish_member_receipt(
                member,
                checkpoint_pin,
                **stage,
                phase="complete",
                active_dependencies_sha256="ef" * 32,
            )
        return publish_member_receipt(member, checkpoint_pin, **stage, phase="staged")

    monkeypatch.setattr(managed_fleet.Member, "step", step)
    with pytest.raises(ValueError, match="existing fleet"):
        call("--cancel")
    assert not list(state.iterdir())
    assert call()["pending"]
    with pytest.raises(ValueError, match="cannot skip a migration"):
        call("--cancel")
    with pytest.raises(ValueError, match="matching interrupted migration"):
        call("--cancel", "--copy-file-id", "ab" * 16)
    assert call()["cursor"] == 1
    source.unlink()
    before = control.read_bytes()
    approval = tmp_path / "approval"
    preview = call("--dry-run", "--cancel")
    assert preview["requested_action"] == "cancel"
    assert preview["targets"][1]["progress"] is None
    approval.write_text(json.dumps(preview))
    flags = ("--cancel", "--expect-progress", str(approval))
    with pytest.raises(ValueError, match="matching interrupted migration"):
        call("--cancel", "--copy-file-id", "ab" * 16)

    if race == "member_started":
        # A writer obtained the member lock during the slow prefix reopen.
        # Its planned receipt can already have an unacknowledged native copy.
        def concurrent_writer(member, **kwargs):
            result = step(member, **kwargs)
            pin = lifecycle.CheckpointPin(second, fleet_sha256=preview["plan_sha256"])
            instance = managed_fleet.Member(
                managed.StorePin(tmp_path / "right", None, migration=True),
                member.plan,
                member.options,
                member.operator,
                {},
                second,
            )
            publish_member_receipt(instance, pin, phase="planned")
            return result

        monkeypatch.setattr(managed_fleet.Member, "step", concurrent_writer)
        with pytest.raises(ValueError, match="checkpoint changed during rollout"):
            call(*flags)
        with pytest.raises(ValueError, match="cannot skip a migration"):
            call("--dry-run", "--cancel")
        assert control.read_bytes() == before
        return

    save = lifecycle.LockedCheckpoint.save

    def lose_reply(checkpoint, progress, **kwargs):
        fd = os.open(second.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            save(checkpoint, progress, **kwargs)
        finally:
            os.close(fd)
        raise OSError("lost stop reply")

    with monkeypatch.context() as lost:
        lost.setattr(lifecycle.LockedCheckpoint, "save", lose_reply)
        with pytest.raises(OSError, match="lost stop reply"):
            call(*flags)
    result = call("--cancel")
    assert result["phase"] == "cancelled" and not result["cancelled_member"]
    assert result["cursor"] == 1
    assert call("--verify-phase", "cancelled")["verified_members"] == 1
    assert verified == [first, first, first]
    assert not second.exists()


@pytest.mark.parametrize("target", ["fleet", "member"])
@pytest.mark.parametrize("field", ["table_id", "stage_id"])
def test_migration_retry_requires_identity_on_both_checkpoints(
    tmp_path, monkeypatch, target, field
):
    import managed_fleet
    from recovery import lifecycle

    call, state, source = mock_migration_fleet(tmp_path)

    def stage(member, *, checkpoint_pin, **kwargs):
        return publish_member_receipt(
            member,
            checkpoint_pin,
            phase="staged",
            table_id=4,
            stage_id="af" * 16,
            file_id="ab" * 16,
            rows=0,
            staged_file_sha256="cd" * 32,
        )

    monkeypatch.setattr(managed_fleet.Member, "step", stage)
    assert call()["pending"]
    source.unlink()
    path = state / ("fleet.json" if target == "fleet" else "members/0.json")
    receipt = json.loads(path.read_bytes())
    receipt.pop("tag")
    receipt.pop("pending_" + field if target == "fleet" else field)
    incomplete = lifecycle._checkpoint_bytes(
        receipt, (tmp_path / "secret").read_bytes()
    )
    path.write_bytes(incomplete)
    opened = Mock(side_effect=AssertionError("unexpected SDK call"))
    monkeypatch.setattr(managed_fleet.Member, "step", opened)
    for args in [("--dry-run",), ()]:
        with pytest.raises(
            ValueError, match=f"migration {field.removesuffix('_id')} ID"
        ):
            call(*args)
        assert path.read_bytes() == incomplete
    opened.assert_not_called()


@pytest.mark.parametrize("phase", ["staged", "complete"])
def test_fleet_migration_resume_checks_staged_file_and_rows(phase):
    import managed_fleet

    member = Mock(plan={"operation": "migrate"})
    progress = dict(
        pending_file_id="ab" * 16,
        pending_rows=0,
        pending_file_sha256="cd" * 32,
        pending_table_id=4,
        pending_stage_id="af" * 16,
    )
    receipt = dict(
        phase=phase,
        file_id="ab" * 16,
        rows=0,
        staged_file_sha256="cd" * 32,
        table_id=4,
        stage_id="af" * 16,
    )
    member.progress.return_value = receipt
    managed_fleet._check_pending(progress, member)
    for conflict in (
        dict(file_id="ff" * 16),
        dict(rows=1),
        dict(phase="planned"),
        dict(staged_file_sha256="ff" * 32),
        dict(table_id=7),
        dict(stage_id="bf" * 16),
    ):
        member.progress.return_value = dict(receipt, **conflict)
        with pytest.raises(ValueError, match="checkpoint regressed"):
            managed_fleet._check_pending(progress, member)


@pytest.mark.parametrize(
    "invalid",
    [
        dict(version=True),
        dict(operation="recover", phase="complete"),
        dict(phase="reclaiming"),
        dict(phase="copying", rows=2),
        dict(phase="copying", rows=False, file_id="dd" * 16),
        dict(phase="copying", rows=2**64, file_id="dd" * 16),
        dict(phase="cancelling", rows=2),
        dict(phase="cancelling", rows=0, file_id="dd" * 16),
        dict(phase="cancelled", rows=2, cancelled_version=None),
        dict(phase="cancelled", cancelled_version="not-a-file"),
        dict(phase="complete", file_id="ab" * 16),
    ],
)
def test_rotation_rejects_inconsistent_signed_state(tmp_path, invalid):
    from recovery import lifecycle

    plan = rotation()
    db = Mock()
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    state = dict(lifecycle._initial(plan, "rotate", None, checkpoint=path), **invalid)
    encoded = lifecycle._checkpoint_bytes(state, secret)
    path.write_bytes(encoded)
    path.chmod(0o600)
    with pytest.raises(
        ValueError, match="invalid lifecycle checkpoint|invalid identifier"
    ):
        advance(db, plan, path, operator_secret=secret, cancel=True)
    assert path.read_bytes() == encoded
    assert not db.mock_calls


@pytest.mark.parametrize("boundary", ["secret", "open", "configure"])
@pytest.mark.parametrize("fault", ["keyring", "checkpoint", "member", "state"])
def test_fleet_rechecks_authority_at_native_boundaries(
    tmp_path, monkeypatch, boundary, fault
):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    current = state / "members/0.json"
    db = Mock()
    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    original = managed_fleet.read_secret

    def change():
        if fault == "keyring":
            (tmp_path / "ring").write_text("changed")
        elif fault in {"member", "state"}:
            (current.parent if fault == "member" else state).chmod(0o750)
        else:
            fleet_receipt(tmp_path, "left", current, phase="copying", rows=2)

    def secret(path):
        value = original(path)
        if boundary == "secret" and current.parent.exists():
            change()
        return value

    def open_store(*args, **kwargs):
        if boundary == "open":
            change()
        return nullcontext(db)

    monkeypatch.setattr(managed_fleet, "read_secret", secret)
    af.open.side_effect = open_store
    if boundary == "configure":
        db.configure_protected_tables.side_effect = lambda *args, **kwargs: change()
    with pytest.raises(
        ValueError,
        match="authority changed|checkpoint changed before resume|directory changed or no longer private",
    ):
        call()
    assert af.open.call_count == int(boundary != "secret")
    assert db.configure_protected_tables.call_count == int(boundary == "configure")
    db.protected_table.assert_not_called()
    assert json.loads((state / "fleet.json").read_bytes())["phase"] == "planned"


def test_fleet_pins_inactive_receipts_across_resumed_pages(tmp_path, monkeypatch):
    import managed_fleet
    from recovery.lifecycle import CheckpointPin

    call, _, state = mock_fleet(tmp_path)
    first = state / "members/0.json"
    later = state / "members/1.json"
    control = state / "fleet.json"

    def unexpected_successor(**kwargs):
        later.write_bytes(b"out of order")
        return {"phase": "complete"}

    step = Mock(side_effect=unexpected_successor)
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    with pytest.raises(ValueError, match="fleet member checkpoint changed"):
        call()
    planned = control.read_bytes()
    assert json.loads(planned)["phase"] == "planned"
    with pytest.raises(ValueError, match="unexpected future fleet member"):
        call()
    later.unlink()
    later.symlink_to("missing")
    with pytest.raises(ValueError, match="invalid fleet member checkpoint"):
        call()
    later.unlink()
    assert control.read_bytes() == planned
    step.assert_called_once()

    # Reconcile a lost response for the active member, then resume the next
    # member in the middle of a copy without reopening the previous store.
    step.side_effect = None
    step.return_value = fleet_receipt(
        tmp_path, "left", first, phase="complete", rows=4, file_id="cd" * 16
    )
    assert call()["cursor"] == 1
    verify = Mock(return_value=(first, CheckpointPin(first).generation))
    monkeypatch.setattr(managed_fleet.Member, "verify", verify)
    step.return_value = fleet_receipt(tmp_path, "right", later, phase="copying", rows=2)
    assert call()["pending"]
    pending = control.read_bytes()
    fleet_receipt(tmp_path, "left", first, phase="copying", rows=2)
    with pytest.raises(ValueError, match="published fleet member checkpoint regressed"):
        call()
    first.unlink()
    with pytest.raises(ValueError, match="missing published fleet member"):
        call()
    assert control.read_bytes() == pending
    assert step.call_count == 3
    verify.assert_called_once()


@pytest.mark.parametrize("boundary", ["reclaims", "open", "configure", "coverage"])
def test_managed_inspection_rechecks_embedded_mount(tmp_path, monkeypatch, boundary):
    from recovery import managed

    tables = tmp_path / "embedded/tables"
    tables.mkdir(parents=True)
    db = Mock()
    db.pending_plaintext_migrations.return_value = []
    db.list_tables.return_value = ["docs"]
    af = Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    monkeypatch.setattr(managed, "_collect", Mock(return_value={}))

    def replace_tables(*args):
        tables.rename(tmp_path / "old_tables")
        tables.mkdir()
        return {}

    if boundary == "open":

        def replace_during_open(*args, **kwargs):
            replace_tables()
            return nullcontext(db)

        af.open.side_effect = replace_during_open
    elif boundary == "configure":
        db.configure_protected_tables.side_effect = lambda *args, **kwargs: (
            replace_tables()
        )
    else:
        monkeypatch.setattr(
            managed,
            "_completed_reclaims" if boundary == "reclaims" else "_components",
            replace_tables,
        )
    with pytest.raises(ValueError, match="store changed during inspection"):
        managed.inspect(tmp_path, {}, secrets.token_bytes(32))
    assert af.open.call_count == int(boundary != "reclaims")
    assert db.configure_protected_tables.call_count == int(
        boundary in {"configure", "coverage"}
    )
    assert db.list_tables.call_count == 2 * int(boundary == "coverage")


@pytest.mark.parametrize(
    "fault", ["missing", "duplicate", "published", "reservation", "reordered"]
)
def test_managed_inspection_rechecks_table_coverage(
    tmp_path, monkeypatch, fault, rewrap_table
):
    from recovery import managed

    tables = tmp_path / "embedded/tables"
    tables.mkdir(parents=True)
    (tables / "2.aflite").touch()
    af, db = Mock(), Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    db.protected_table.return_value = rewrap_table
    before, after = ["default", "docs"], ["docs", "default"]
    jobs = [[], []]
    if fault == "missing":
        jobs[0] = None
    elif fault == "duplicate":
        before.append("docs")
    elif fault == "published":
        after.append("other")
    elif fault == "reservation":
        # The catalog can reserve the target before creating its first file.
        jobs[1] = [
            dict(table="other", table_id=3, file_id="aa" * 16, stage_id="bb" * 16)
        ]
    db.pending_plaintext_migrations.side_effect = jobs
    db.list_tables.side_effect = [before, after]
    if fault == "reordered":
        receipt = managed.inspect(tmp_path, {}, bytes(32))
        assert list(receipt["tables"]) == ["docs"]
    else:
        with pytest.raises(ValueError, match="migration|managed table inventory"):
            managed.inspect(tmp_path, {}, bytes(32))


@pytest.mark.parametrize("boundary", ["repin", "close"])
def test_cold_active_pin_rejects_in_place_changes(tmp_path, boundary):
    from recovery import managed

    tables = tmp_path / "embedded/tables"
    tables.mkdir(parents=True)
    active = tables / "2.aflite"
    active.write_bytes(b"verified")
    pin = managed.StorePin(tmp_path, None)
    pin.pin_cold_active(2, None)
    pin.pin_cold_active(2, None)
    pin.confirm_active_close()
    active.write_bytes(b"changed after native authentication")
    with pytest.raises(ValueError, match="managed active generation changed"):
        if boundary == "repin":
            pin.pin_cold_active(2, None)
        else:
            pin.confirm_active_close()


@pytest.mark.parametrize(
    "boundary", ["next_table", "close", "coverage", "retained_write", "active_write"]
)
@pytest.mark.parametrize("member", ["1.aflite", "1-" + "ab" * 16 + ".aflite"])
def test_managed_inspection_requires_same_files_through_receipt(
    tmp_path, monkeypatch, boundary, member
):
    from recovery import managed

    tables = tmp_path / "embedded/tables"
    tables.mkdir(parents=True)
    published = tables / member
    published.write_bytes(b"old")
    db = Mock()
    db.pending_plaintext_migrations.return_value = []
    db.list_tables.return_value = ["first", "second"]
    af = Mock()
    af.open.return_value.__enter__ = Mock(return_value=db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)

    def replace():
        # Preserve the name and length. The manifest of tracked paths alone
        # cannot establish which generation the first table authenticated.
        candidate = tmp_path / "replacement"
        candidate.write_bytes(b"new")
        candidate.replace(published)

    def collect(name, *_):
        if name == "second" and boundary == "next_table":
            replace()
        return {"table_id": 1 if name == "first" else 2, "version": None}

    def close(*_):
        if boundary == "close":
            replace()

    def coverage(*_):
        if boundary == "coverage":
            replace()
        if boundary in ("retained_write", "active_write"):
            published.write_bytes(b"changed in place")
            role = "retired" if boundary == "retained_write" else "active"
            return [(None, {"member": member, "state": role}, None)]
        return [(None, {"member": "1.aflite", "state": "active"}, None)]

    af.open.return_value.__exit__ = Mock(side_effect=close)
    monkeypatch.setattr(managed, "_collect", collect)
    monkeypatch.setattr(managed, "_components", coverage)
    with pytest.raises(
        ValueError, match="managed generation changed during inspection"
    ):
        managed.inspect(tmp_path, {}, secrets.token_bytes(32))
    assert published.read_bytes() == (
        b"changed in place"
        if boundary in ("retained_write", "active_write")
        else b"new"
    )


@pytest.mark.parametrize("target", ["left/embedded", "left", "state"])
def test_fleet_rejects_aliased_embedded_roots(tmp_path, monkeypatch, target):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    step = Mock()
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    other = tmp_path / "right/embedded"
    other.rmdir()
    other.symlink_to(tmp_path / target, target_is_directory=True)
    for flags in (("--dry-run",), ()):
        with pytest.raises(ValueError, match="independent managed storage"):
            call(*flags)
    step.assert_not_called()
    assert not list(state.iterdir())


@pytest.mark.parametrize("target", ["left/embedded/tables", "state", "state/members"])
@pytest.mark.parametrize("during_step", [False, True])
def test_fleet_migration_checks_table_mounts(
    tmp_path, monkeypatch, target, during_step
):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    source = tmp_path / "source"
    source.write_bytes(b"fixture")
    (tmp_path / "rotate").write_text(
        json.dumps(
            dict(
                operation="migrate",
                table="docs",
                schema={"storage_mode": "protected_document"},
                source=str(source),
                source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
            )
        )
    )
    (tmp_path / "left/embedded/tables").mkdir()
    right = tmp_path / "right/embedded/tables"
    path_type = type(right)
    original = path_type.lstat

    def mount(**kwargs):
        def mounted(path):
            return original(tmp_path / target if path == right else path)

        monkeypatch.setattr(path_type, "lstat", mounted)
        return dict(phase="staged", rows=1, file_id="ab" * 16)

    step = Mock(side_effect=mount)
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    if not during_step:
        if target == "state/members":
            # Resume after the coordinator created its private member directory.
            initial = dict(
                version=1,
                operation="fleet",
                phase="planned",
                cursor=0,
                plan_sha256=call("--dry-run")["plan_sha256"],
            )
            control = state / "fleet.json"
            saved = lifecycle._checkpoint_bytes(
                initial, (tmp_path / "secret").read_bytes()
            )
            control.write_bytes(saved)
            control.chmod(0o600)
            (state / "members").mkdir(mode=0o700)
        mount()
        with pytest.raises(ValueError, match="duplicate or nested|keep fleet state"):
            call("--dry-run")
    with pytest.raises(ValueError, match="duplicate or nested|keep fleet state"):
        call()
    if during_step:
        step.assert_called_once()
        assert json.loads((state / "fleet.json").read_bytes())["phase"] == "planned"
    else:
        step.assert_not_called()
        if target == "state/members":
            assert control.read_bytes() == saved
            assert not list((state / "members").iterdir())
        else:
            assert not list(state.iterdir())


def test_fleet_approval_and_progress_bind_embedded_directory(tmp_path, monkeypatch):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    embedded = tmp_path / "right/embedded"
    original = tmp_path / "original"
    step = Mock()
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    preview = call("--dry-run")
    embedded.rename(original)
    embedded.mkdir()
    with pytest.raises(ValueError, match="approved plan"):
        call("--expect-plan-sha256", preview["plan_sha256"])
    step.assert_not_called()
    assert not list(state.iterdir())

    def swap_peer(**kwargs):
        embedded.rmdir()
        original.rename(embedded)
        return {"phase": "complete"}

    step.side_effect = swap_peer
    with pytest.raises(ValueError, match="store changed"):
        call()
    control = state / "fleet.json"
    saved = control.read_bytes()
    assert json.loads(saved)["phase"] == "planned"
    for flags in (("--dry-run",), (), ("--cancel",)):
        with pytest.raises(ValueError, match="plan changed"):
            call(*flags)
    assert control.read_bytes() == saved
    step.assert_called_once()


@pytest.mark.parametrize(
    "invalid",
    [
        dict(operation_id="00" * 16),
        dict(expected_file_id="00" * 16),
        dict(file_key_id="old\x00new"),
        dict(field_key_id="é" * 513),
    ],
    ids=["operation", "source", "file-key", "field-key"],
)
def test_invalid_rotation_cannot_strand_earlier_members(tmp_path, monkeypatch, invalid):
    import managed_fleet

    call, rows, state = mock_fleet(tmp_path)
    rows[-1]["plan"] = "last"
    later = tmp_path / "last"
    later.write_text(json.dumps(dict(rotation(), **invalid)))
    step = Mock(side_effect=AssertionError("mutated an earlier member"))
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    for flags in [("--dry-run",), (), ("--cancel",)]:
        with pytest.raises(ValueError, match="invalid rotation"):
            call(*flags)
        assert not list(state.iterdir())
    step.assert_not_called()

    # The limit is inclusive and counts UTF-8 bytes, not code points.
    later.write_text(json.dumps(dict(rotation(), field_key_id="é" * 512)))
    assert call("--dry-run")["phase"] == "planned"
    assert not list(state.iterdir())


@pytest.mark.parametrize("kind", ["recover", "retire", "rotate", "rewrap"])
@pytest.mark.parametrize(
    "name", ["default", "docs\x00suffix", "é" * 513], ids=("default", "nul", "size")
)
def test_fleet_requires_named_table_before_dispatch(
    tmp_path, monkeypatch, kind, name, rewrap_table
):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    if kind == "rotate":
        plan = rotation()
    elif kind == "rewrap":
        plan = rewrap_plan(rewrap_table, secrets.token_bytes(32), "file", "new")
    else:
        plan = dict(
            operation=kind,
            table="docs",
            expected_file_id="ab" * 16,
            version=None,
            envelope_sha256="cd" * 32,
        )
    target = tmp_path / "rotate"
    target.write_text(json.dumps(dict(plan, table=name)))
    step = Mock(side_effect=AssertionError("attempted to open invalid member"))
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    for flags in [("--dry-run",), ()]:
        with pytest.raises(ValueError, match="invalid lifecycle table"):
            call(*flags)
        assert not list(state.iterdir())
    step.assert_not_called()
    target.write_text(json.dumps(dict(plan, table="é" * 512)))
    assert call("--dry-run")["phase"] == "planned"


def test_fleet_preflight_checks_entire_roster_before_mutation(tmp_path, monkeypatch):
    import managed_fleet

    call, rows, state = mock_fleet(tmp_path)
    step = Mock(
        side_effect=lambda **kw: copy_receipt(tmp_path, "left", kw["checkpoint_pin"], 2)
    )
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    rows[1]["directory"] = "left"
    with pytest.raises(ValueError, match="duplicate"):
        call()
    rows[1]["directory"] = "right"
    rows[1]["directory_owner"] = "missing-keyring"
    with pytest.raises(ValueError, match="invalid managed fleet member"):
        call()
    del rows[1]["directory_owner"]
    # A remounted, byte-identical keyring between steps preserves approval.
    ring = tmp_path / "ring"
    ring.rename(tmp_path / "ring1")
    ring.symlink_to("ring1")
    preview = call("--dry-run")
    (tmp_path / "ring2").write_bytes(ring.read_bytes())
    ring.unlink()
    ring.symlink_to("ring2")
    assert preview["targets"][0]["store"] != preview["targets"][1]["store"]
    assert not list(state.iterdir())
    rows.reverse()
    with pytest.raises(ValueError, match="approved plan"):
        call("--expect-plan-sha256", preview["plan_sha256"])
    rows.reverse()
    assert not list(state.iterdir())
    step.assert_not_called()
    assert (
        call("--expect-plan-sha256", preview["plan_sha256"])["plan_sha256"]
        == preview["plan_sha256"]
    )
    rows.reverse()
    with pytest.raises(ValueError, match="plan changed"):
        call()
    rows.reverse()
    (tmp_path / "ring").write_text("changed")
    with pytest.raises(ValueError, match="plan changed"):
        call()
    step.assert_called_once()


@pytest.mark.parametrize(
    "length",
    [0, 31, -8, -1, None],
    ids=["empty", "partial", "partial-tag", "missing-brace", "synced"],
)
def test_fleet_restarts_interrupted_first_intent(tmp_path, monkeypatch, length):
    import managed_fleet

    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    secret = tmp_path / "secret"
    secret.write_bytes(secrets.token_bytes(32))
    secret.chmod(0o600)
    (tmp_path / "db/embedded").mkdir(parents=True)
    (tmp_path / "ring").write_text("{}")
    (tmp_path / "options").write_text(
        json.dumps(dict(file_keyring="ring", field_keyring="ring"))
    )
    (tmp_path / "rotate").write_text(json.dumps(rotation()))
    member = dict(
        directory="db", plan="rotate", operator_secret="secret", options="options"
    )
    plan = tmp_path / "fleet"
    plan.write_text(json.dumps(dict(version=1, members=[member])))

    def call(*flags):
        return managed_fleet.run(
            [
                "--plan",
                str(plan),
                "--state-dir",
                str(state),
                "--operator-secret-file",
                str(secret),
                *flags,
            ]
        )

    step = Mock(
        side_effect=lambda **kw: copy_receipt(tmp_path, "db", kw["checkpoint_pin"], 2)
    )
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    # Keep a copy of the actual private staging file as it would appear
    # after process death. Normal exception cleanup removes the original.
    orphan = state / (".lifecycle-" + secrets.token_hex(16))

    def interrupt(source, target, **kwargs):
        assert target == "fleet.json"
        orphan.write_bytes((state / source).read_bytes()[:length])
        orphan.chmod(0o600)
        raise OSError("interrupted initial rename")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", interrupt)
        with pytest.raises(OSError, match="interrupted initial rename"):
            call()
    step.assert_not_called()
    original = orphan.read_bytes()
    assert call("--dry-run")["phase"] == "planned"
    assert list(state.iterdir()) == [orphan]
    orphan.write_bytes(b"unrelated")
    with pytest.raises(ValueError, match="unexpected lifecycle staging"):
        call()
    if length is None:
        contents = json.loads(original)
        contents["tag"] = "0" * 64
        orphan.write_bytes(json.dumps(contents).encode())
        with pytest.raises(ValueError, match="unexpected lifecycle staging"):
            call()
    orphan.write_bytes(original)
    orphan.chmod(0o644)
    with pytest.raises(ValueError, match="invalid lifecycle checkpoint"):
        call()
    orphan.chmod(0o600)
    (state / "members").mkdir(mode=0o700)
    with pytest.raises(ValueError, match="expected empty fleet"):
        call()
    (state / "members").rmdir()
    step.assert_not_called()
    assert call()["phase"] == "running"
    assert orphan.read_bytes() == original
    step.assert_called_once()


def test_checkpoint_publication_rechecks_locked_directory(tmp_path, monkeypatch):
    from recovery import lifecycle

    directory = tmp_path / "state"
    directory.mkdir(mode=0o700)
    path = directory / "member"
    secret = secrets.token_bytes(32)
    state = lifecycle._initial(rotation(), "rotate", None, checkpoint=path)
    sync = os.fsync
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)

    def substitute(target):
        sync(target)
        if target == fd:
            contents = path.read_bytes()
            directory.rename(tmp_path / "original")
            directory.mkdir(mode=0o700)
            path.write_bytes(contents)
            path.chmod(0o600)

    try:
        with pytest.raises(ValueError, match="oversized"):
            lifecycle._save(path, fd, dict(state, extra="x" * 4096), secret, None)
        assert not path.exists()
        monkeypatch.setattr(os, "fsync", substitute)
        with pytest.raises(ValueError, match="checkpoint changed during sync"):
            lifecycle._save(path, fd, state, secret, lifecycle._generation(path, fd))
        with pytest.raises(ValueError, match="checkpoint directory changed"):
            lifecycle._save(path, fd, state, secret, lifecycle._generation(path, fd))
    finally:
        os.close(fd)


@pytest.mark.parametrize("operation", ["migrate", "rotate", "recover", "retire"])
@pytest.mark.parametrize(
    "change",
    ["rollback", "authority", "late_authority", "replace", "inventory", "policy"],
)
def test_terminal_retry_binds_live_verification_to_checkpoint(
    tmp_path, operation, change, monkeypatch
):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    file_id = "cc" * 16
    if operation == "migrate":
        plan = dict(
            operation=operation,
            table="docs",
            source="source",
            source_sha256="ea" * 32,
            schema={"managed_encryption": {}},
        )
    elif operation == "rotate":
        plan = rotation()
    else:
        plan = dict(
            operation=operation,
            table="docs",
            expected_file_id=file_id,
            version=None,
            envelope_sha256="ee" * 32,
        )
    db = Mock()
    db.list_tables.return_value = ["docs"]
    table = db.protected_table.return_value
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version="aa" * 16, presence="file"),
            dict(
                role="retired",
                version=None,
                presence="missing" if operation == "retire" else "file",
            ),
        ]
    )
    table.policy.return_value = dict(
        retired_generations=dict(
            files=[dict(version=None, keys=dict(file_envelope_sha256=[238] * 32))]
        )
    )
    initial = advance(db, plan, path, operator_secret=secret, dry_run=True)

    def publish(state):
        path.write_text(json.dumps(dict(state, tag=lifecycle._tag(state, secret))))
        path.chmod(0o600)

    active = dict(
        file_id=file_id, file_wrapping_key_id="new", field_wrapping_key_id="new"
    )
    complete = dict(
        initial,
        phase="complete",
        active_dependencies_sha256=canonical_json_sha256(active),
    )
    if operation in ("migrate", "rotate"):
        complete.update(file_id=file_id, rows=6)
    if operation == "migrate":
        complete.update(staged_file_sha256="ac" * 32, table_id=4, stage_id="af" * 16)
        table.file_inventory.return_value["table_id"] = 4
        table.policy.return_value["policy"] = dict(table_id=4)
    if operation == "rotate":
        table.policy.return_value["field_rekey"] = rotation_job(plan, file_id, rows=6)
        table.policy.return_value["retired_generations"]["files"] = [
            rotation_source(plan)
        ]
        table.file_inventory.return_value["file_generations"][0]["version"] = file_id
    publish(complete)

    def inspect(**kwargs):
        if change == "rollback":
            publish(initial)
        elif change == "policy" and table.policy.called:
            # The writer fence can change even when file_id, envelope
            # descriptors and every physical generation remain identical.
            table.policy.return_value = dict(
                table.policy.return_value, file_rewrap=dict(published=True)
            )
        elif change == "inventory" and table.file_inventory.called:
            # Stale physical observations cannot confirm a completed operation,
            # even if the active file and envelopes still match the checkpoint.
            current, old = table.file_inventory.return_value["file_generations"]
            if operation == "retire":
                old = dict(old, presence="file")
            else:
                current = dict(current, presence="missing")
            table.file_inventory.return_value = dict(file_generations=[current, old])
        return active

    table.key_dependencies.side_effect = inspect

    load = lifecycle._load
    revoked = False

    def read_receipt(*args, **kwargs):
        nonlocal revoked
        receipt = load(*args, **kwargs)
        if table.key_dependencies.called:
            if change == "replace":
                path.rename(tmp_path / "old")
                publish(complete)
            elif change == "late_authority":
                revoked = True
        return receipt

    monkeypatch.setattr(lifecycle, "_load", read_receipt)

    def check():
        if revoked or (change == "authority" and table.key_dependencies.called):
            raise ValueError("authority changed")

    expected = "authority changed" if "authority" in change else "checkpoint changed"
    if change == "inventory":
        expected = "generation inventory changed"
    elif change == "policy":
        expected = "managed policy changed"
    with pytest.raises(ValueError, match=expected):
        advance(db, plan, path, operator_secret=secret, check_current=check)
    db.migrate_plaintext_table.assert_not_called()
    table.rekey_field.assert_not_called()
    table.reclaim_retired_file.assert_not_called()


@pytest.mark.parametrize("phase", ["complete", "cancelled", "verified"])
def test_fleet_verification_never_starts_missing_operation(tmp_path, phase):
    path = tmp_path / "missing"
    db = Mock()
    plan = (
        rotation()
        if phase != "verified"
        else dict(
            operation="retire",
            table="docs",
            expected_file_id="ab" * 16,
            version=None,
            envelope_sha256="cd" * 32,
        )
    )
    with pytest.raises(ValueError, match="unexpected fleet member"):
        advance(
            db, plan, path, operator_secret=secrets.token_bytes(32), verify_phase=phase
        )
    assert not path.exists() and not db.mock_calls


@pytest.mark.parametrize("fault", ["replace", "authority"])
def test_resume_checks_cancellation_intent_after_blocking_read(
    tmp_path, monkeypatch, fault
):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    plan = rotation()
    db = Mock()
    table = db.protected_table.return_value
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
    intent = dict(
        lifecycle._initial(plan, "rotate", None, checkpoint=path),
        phase="cancelling",
        rows=2,
        file_id="ab" * 16,
    )
    original = lifecycle._checkpoint_bytes(intent, secret)
    path.write_bytes(original)
    path.chmod(0o600)
    load = lifecycle._load
    revoked = False

    def read_receipt(*args, **kwargs):
        nonlocal revoked
        state = load(*args, **kwargs)
        if table.key_dependencies.called:
            if fault == "authority":
                revoked = True
            else:
                copy = tmp_path / "replacement"
                copy.write_bytes(original)
                copy.chmod(0o600)
                copy.replace(path)
        return state

    def check():
        if revoked:
            raise ValueError("authority changed")

    monkeypatch.setattr(lifecycle, "_load", read_receipt)
    with pytest.raises(ValueError, match="authority changed|checkpoint changed"):
        advance(
            db, plan, path, operator_secret=secret, cancel=True, check_current=check
        )
    table.rekey_field.assert_not_called()
    assert path.read_bytes() == original


@pytest.mark.parametrize("boundary", ["intent", "refresh"])
def test_retirement_rechecks_authority_after_reading_unlink_intent(
    tmp_path, monkeypatch, boundary
):
    from recovery import lifecycle

    db = Mock()
    table = db.protected_table.return_value
    plan = dict(
        operation="retire",
        table="docs",
        expected_file_id="cc" * 16,
        version=None,
        envelope_sha256="ee" * 32,
    )
    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    monkeypatch.setattr(
        lifecycle, "_predecessor_observation", lambda *_, **kwargs: ("file", {})
    )
    assert advance(db, plan, path, operator_secret=secret)["phase"] == "verified"
    load = lifecycle._load
    revoked = False

    def read_receipt(*args, **kwargs):
        nonlocal revoked
        receipt = load(*args, **kwargs)
        if boundary == "intent" and receipt["phase"] == "reclaiming":
            revoked = True
        return receipt

    approved = False

    def approve():
        nonlocal revoked, approved
        # Membership still agrees, but the last approval wait can outlive
        # this invocation's authority to operate on the local mount.
        if boundary == "refresh" and approved:
            revoked = True
        approved = True

    def check():
        if revoked:
            raise ValueError("authority changed")

    monkeypatch.setattr(lifecycle, "_load", read_receipt)
    with pytest.raises(ValueError, match="authority changed"):
        advance(
            db,
            plan,
            path,
            operator_secret=secret,
            reclaim=True,
            check_current=check,
            before_reclaim=approve,
        )
    table.reclaim_retired_file.assert_not_called()
    assert json.loads(path.read_text())["phase"] == "reclaiming"


@pytest.mark.parametrize("boundary", ["authenticate", "approval", "receipt", "reclaim"])
@pytest.mark.parametrize("change", ["active", "presence", "digest"])
def test_predecessor_stays_bound_across_lifecycle_steps(
    tmp_path, monkeypatch, boundary, change
):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    plan = dict(
        operation="recover" if boundary == "authenticate" else "retire",
        table="docs",
        expected_file_id="cc" * 16,
        version=None,
        envelope_sha256="ee" * 32,
    )
    db = Mock()
    table = db.protected_table.return_value
    keys = dict(file_id=plan["expected_file_id"])
    table.key_dependencies.return_value = keys
    retired = dict(role="retired", version=None, presence="file")
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version="aa" * 16, presence="file"),
            retired,
        ]
    )
    envelope = dict(file_envelope_sha256=[238] * 32)
    table.policy.return_value = dict(
        retired_generations=dict(files=[dict(version=None, keys=envelope)])
    )

    def drift(*args, **kwargs):
        if boundary == "reclaim":
            retired["presence"] = "missing"
        if change == "active":
            keys["file_id"] = "bb" * 16
        elif change == "presence":
            retired["presence"] = "file" if boundary == "reclaim" else "missing"
        else:
            envelope["file_envelope_sha256"] = [0] * 32

    def step(**kwargs):
        return advance(db, plan, path, operator_secret=secret, **kwargs)

    before_reclaim = drift if boundary == "approval" else None
    if boundary == "authenticate":
        table.verify_retired_file.side_effect = drift
    else:
        assert step()["phase"] == "verified"
        if boundary == "reclaim":
            table.reclaim_retired_file.side_effect = drift
        elif boundary == "receipt":
            load = lifecycle._load
            approved = False

            def read_receipt(*args, **kwargs):
                current = load(*args, **kwargs)
                if approved:
                    drift()
                return current

            def approve():
                nonlocal approved
                approved = True

            before_reclaim = approve
            monkeypatch.setattr(lifecycle, "_load", read_receipt)

    with pytest.raises(ValueError, match="changed|reclaim not confirmed"):
        step(
            reclaim=boundary != "authenticate",
            before_reclaim=before_reclaim,
        )
    if boundary != "reclaim":
        table.reclaim_retired_file.assert_not_called()
    assert json.loads(path.read_text())["phase"] == (
        "planned" if boundary == "authenticate" else "reclaiming"
    )


@pytest.mark.parametrize(
    "kind,phase,cursor,receipts",
    [
        ("recover", "complete", 2, ["complete", None]),
        ("recover", "verifying", 2, ["complete", "planned"]),
        ("retire", "verified", 0, ["verified", "reclaiming"]),
        ("retire", "reclaiming", 1, ["verified", "verified"]),
        ("retire", "reclaiming", 0, ["reclaiming", "complete"]),
        ("retire", "confirming", 2, ["complete", "verified"]),
        ("retire", "complete", 2, ["reclaiming", "complete"]),
        ("retire", "running", 1, ["verified", "complete"]),
    ],
)
def test_fleet_checks_recovery_and_reclaim_receipts_before_open(
    tmp_path, monkeypatch, kind, phase, cursor, receipts
):
    import managed_fleet
    from recovery import lifecycle, managed

    call, members, state = mock_fleet(tmp_path)
    plan = dict(
        operation=kind,
        table="docs",
        expected_file_id="ab" * 16,
        version=None,
        envelope_sha256="cd" * 32,
    )
    (tmp_path / kind).write_text(json.dumps(plan))
    for row in members:
        row["plan"] = kind
    preview = call("--dry-run")
    control = dict(
        version=1,
        operation="fleet",
        plan_sha256=preview["plan_sha256"],
        phase=phase,
        cursor=cursor,
        pending=False,
    )
    control["receipts_sha256"] = "bc" * 32
    secret = (tmp_path / "secret").read_bytes()

    def save(path, value):
        path.write_bytes(lifecycle._checkpoint_bytes(value, secret))
        path.chmod(0o600)

    save(state / "fleet.json", control)
    (state / "members").mkdir(mode=0o700)
    for index, status in enumerate(receipts):
        if status:
            store = managed.store_identity(tmp_path / members[index]["directory"], None)
            receipt = lifecycle._initial(
                plan, kind, store, checkpoint=state / "members" / f"{index}.json"
            )
            if status in ("verified", "reclaiming", "complete"):
                receipt["active_dependencies_sha256"] = "ef" * 32
            save(state / "members" / f"{index}.json", dict(receipt, phase=status))

    step = Mock()
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    flags = ["--reclaim"] if phase in ("verified", "reclaiming") else []
    for opts in (["--dry-run", *flags], flags):
        with pytest.raises(ValueError, match="fleet member checkpoint"):
            call(*opts)
    step.assert_not_called()


def mock_history_fleet(
    tmp_path,
    monkeypatch,
    kind="retire",
    version=None,
    fault=None,
    *,
    last_plan="rotate",
):
    call, rows, state = mock_fleet(tmp_path)
    rows[-1]["plan"] = last_plan
    plan = dict(
        operation=kind,
        table="docs",
        expected_file_id="ab" * 16,
        version=version,
        envelope_sha256="cd" * 32,
    )
    (tmp_path / "rotate").write_text(json.dumps(plan))
    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    stores = {}
    af.open.side_effect = lambda directory, **_: nullcontext(stores[directory])
    files = []
    removals = []

    def prepare(directory, table_id):
        tables = directory / "embedded/tables"
        tables.mkdir()
        (tables / f"{table_id}-{'ab' * 16}.aflite").write_bytes(b"active")
        path = tables / (str(table_id) + ("-" + version if version else "") + ".aflite")
        path.write_bytes(b"retained")
        db = stores[directory] = Mock()
        table = db.protected_table.return_value
        table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
        table.policy.return_value = dict(
            policy=dict(table_id=table_id),
            retired_generations=dict(
                files=[
                    dict(
                        version=bytes.fromhex(version) if version else None,
                        keys=dict(
                            file_envelope_sha256=bytes.fromhex(plan["envelope_sha256"])
                        ),
                    )
                ]
            ),
        )
        table.file_inventory.side_effect = lambda **_: dict(
            table_id=table_id,
            file_generations=[
                dict(role="active", version="ab" * 16, presence="file"),
                dict(
                    role="retired",
                    version=version,
                    presence="file" if path.exists() else "missing",
                ),
            ],
        )

        def remove(*args, **kwargs):
            if not path.exists():
                return False
            path.unlink()
            removals.append(path)
            if fault == "reappear" and len(removals) == 1:
                raise OSError("lost unlink reply")
            return True

        table.reclaim_retired_file.side_effect = remove
        files.append(path)
        return table

    left, right = (
        prepare(tmp_path / row["directory"], n) for n, row in enumerate(rows, 5)
    )
    return call, plan, state, files, removals, left, right


@pytest.mark.parametrize("kind", ["recover", "retire"])
@pytest.mark.parametrize(
    "change",
    [
        dict(version="00" * 16),
        dict(expected_file_id="00" * 16),
        dict(envelope_sha256="00" * 32),
        dict(envelope_sha256=hashlib.sha256(b"").hexdigest()),
    ],
)
def test_invalid_predecessor_cannot_strand_earlier_members(
    tmp_path, monkeypatch, kind, change
):
    call, plan, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch, kind, last_plan="last"
    )
    later = tmp_path / "last"
    later.write_text(json.dumps(dict(plan, **change)))
    for flags in [("--dry-run",), ()]:
        with pytest.raises(ValueError, match="invalid predecessor"):
            call(*flags)
        assert not list(state.iterdir())
    left.verify_retired_file.assert_not_called()
    right.verify_retired_file.assert_not_called()

    # Only null denotes the original unsuffixed generation.
    later.write_text(json.dumps(plan))
    approval = call("--dry-run")
    assert approval["phase"] == "planned"
    assert call("--expect-plan-sha256", approval["plan_sha256"])["cursor"] == 1
    assert call()["phase"] == "verifying"
    assert call()["phase"] == ("verified" if kind == "retire" else "complete")
    assert not removals and all(path.is_file() for path in files)


@pytest.mark.parametrize("action", ["publish", "verify", "cancel", "reclaim"])
def test_fleet_retirement_rejects_active_write_on_cold_close(
    tmp_path, monkeypatch, action
):
    from contextlib import contextmanager

    call, _, state, files, removals, left, _ = mock_history_fleet(tmp_path, monkeypatch)
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    if action != "publish":
        assert call()["phase"] == "verified"
    options = {
        "publish": (),
        "verify": ("--verify-phase", "verified"),
        "cancel": ("--cancel",),
        "reclaim": ("--reclaim",),
    }[action]
    control = state / "fleet.json"
    before = control.read_bytes()
    active = files[0].with_name(f"5-{'ab' * 16}.aflite")
    af = sys.modules["antfly_embedded"]
    original = af.open.side_effect

    @contextmanager
    def opened(directory, **kwargs):
        with original(directory, **kwargs) as db:
            yield db
        if directory == tmp_path / "left":
            active.write_bytes(b"changed after authentication")

    af.open.side_effect = opened
    with pytest.raises(ValueError, match="managed active generation changed"):
        call(*options)
    assert control.read_bytes() == before
    left.reclaim_retired_file.assert_not_called()
    assert not removals
    af.open.side_effect = original
    active.write_bytes(b"active")
    if action == "publish":
        assert call()["phase"] == "verified"
    assert call("--verify-phase", "verified")["verified_members"] == 2


def replace_during_inventory_confirmation(table, source):
    # The second key read starts the blocking confirmation of the SDK
    # inventory. Neither its file ID nor the presence flag changes here.
    table.key_dependencies.reset_mock()

    def confirm(**kwargs):
        if table.key_dependencies.call_count == 2:
            replacement = source.with_suffix(".replacement")
            replacement.write_bytes(source.read_bytes())
            replacement.replace(source)
        return table.key_dependencies.return_value

    table.key_dependencies.side_effect = confirm


@pytest.mark.parametrize("kind", ["recover", "retire"])
def test_fleet_pins_history_before_inventory_confirmation(tmp_path, monkeypatch, kind):
    call, _, state, files, removals, left, _ = mock_history_fleet(
        tmp_path, monkeypatch, kind
    )
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    flags = []
    if kind == "retire":
        assert call()["phase"] == "verified"
        flags = ["--reclaim"]

    previous = (state / "fleet.json").read_bytes()
    replace_during_inventory_confirmation(left, files[0])
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call(*flags)
    assert (state / "fleet.json").read_bytes() == previous
    assert not removals and files[0].is_file()
    left.reclaim_retired_file.assert_not_called()

    left.key_dependencies.side_effect = None
    if kind == "retire":
        assert call(*flags)["cursor"] == 1
        assert removals == [files[0]]
    else:
        assert call()["phase"] == "complete"


@pytest.mark.parametrize(
    "kind,version,fault",
    [
        ("recover", None, "replace"),
        ("retire", "ee" * 16, "modify"),
        ("retire", None, "reappear"),
        ("recover", None, "replace_active"),
        ("retire", None, "change_active"),
    ],
)
def test_fleet_rechecks_physical_predecessors_across_cold_opens(
    tmp_path, monkeypatch, kind, version, fault
):
    from recovery import lifecycle

    call, _, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch, kind, version, fault
    )
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    if fault == "replace_active":
        active = files[0].with_name(f"5-{'ab' * 16}.aflite")

        def replace_active(*args, **kwargs):
            replacement = tmp_path / "replacement"
            replacement.write_bytes(active.read_bytes())
            replacement.replace(active)

        right.verify_retired_file.side_effect = replace_active
        with pytest.raises(ValueError, match="managed active generation changed"):
            call()
        assert call("--dry-run")["phase"] == "verifying"
        right.verify_retired_file.side_effect = None
        assert call()["phase"] == "complete"
        return
    if fault == "replace":
        # A peer can lose the exact generation even with identical bytes,
        # signed catalog, mount, file inventory and member receipt.
        def replace(*args, **kwargs):
            replacement = tmp_path / "replacement"
            replacement.write_bytes(files[0].read_bytes())
            replacement.replace(files[0])

        right.verify_retired_file.side_effect = replace
        with pytest.raises(ValueError, match="managed predecessor changed"):
            call()
        assert call("--dry-run")["phase"] == "verifying"
        right.verify_retired_file.side_effect = None
        assert call()["phase"] == "complete"
        assert not removals
        return

    assert call()["phase"] == "verified"
    if fault == "change_active":
        active = files[1].with_name(f"6-{'ab' * 16}.aflite")
        save = lifecycle._save

        def change_active(path, directory, progress, *args):
            result = save(path, directory, progress, *args)
            if progress["operation"] == "retire" and progress["phase"] == "reclaiming":
                active.write_bytes(b"unexpected")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(lifecycle, "_save", change_active)
            with pytest.raises(ValueError, match="managed active generation changed"):
                call("--reclaim")
        left.reclaim_retired_file.assert_not_called()
        active.write_bytes(b"active")
    elif fault == "modify":
        save = lifecycle._save

        def change_peer(path, directory, progress, *args):
            result = save(path, directory, progress, *args)
            if progress["operation"] == "retire" and progress["phase"] == "reclaiming":
                files[1].write_bytes(b"changed")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(lifecycle, "_save", change_peer)
            with pytest.raises(ValueError, match="managed predecessor changed"):
                call("--reclaim")
        left.reclaim_retired_file.assert_not_called()
        files[1].write_bytes(b"retained")
    else:
        with pytest.raises(OSError, match="lost unlink reply"):
            call("--reclaim")
        assert removals == files[:1]
    assert call("--dry-run", "--reclaim")["cursor"] == 0
    with pytest.raises(ValueError, match="before any reclaim intent"):
        call("--cancel")
    assert call("--reclaim")["cursor"] == 1
    if fault == "reappear":
        # The completed member's verified absence must survive the next
        # member's cold check and the actual unlink admission.
        right.verify_retired_file.side_effect = lambda *a, **k: files[0].write_bytes(
            b"retained"
        )
        with pytest.raises(ValueError, match="managed predecessor changed"):
            call("--reclaim")
        right.reclaim_retired_file.assert_not_called()
        right.verify_retired_file.side_effect = None
        files[0].unlink()
    assert call("--reclaim")["phase"] == "confirming"
    assert call("--reclaim")["phase"] == "complete"
    assert removals == files


def test_cancel_verified_retirement_keeps_the_predecessor(tmp_path, monkeypatch):
    import managed_lifecycle
    from recovery import lifecycle, managed

    _, plan, state, files, removals, table, _ = mock_history_fleet(
        tmp_path, monkeypatch
    )
    checkpoint = state / "retire"
    approval = tmp_path / "approval"
    root = tmp_path / "left"

    def run(command, *flags):
        return managed_lifecycle.run(
            [
                "--directory",
                str(root),
                "--options",
                str(tmp_path / "options"),
                "--operator-secret-file",
                str(tmp_path / "secret"),
                command,
                "--plan",
                str(tmp_path / "rotate"),
                "--checkpoint",
                str(checkpoint),
                *flags,
            ]
        )

    with pytest.raises(ValueError, match="before any reclaim intent"):
        run("advance", "--dry-run", "--cancel")
    verified = run("advance")
    original = checkpoint.read_bytes()
    old_reclaim = run("advance", "--dry-run", "--reclaim")
    preview = run("advance", "--dry-run", "--cancel")
    assert preview == dict(verified, requested_action="cancel")
    approval.write_text(json.dumps(preview))
    approved = ("--expect-progress", str(approval))
    with pytest.raises(ValueError, match="differs from approved"):
        run("advance", "--reclaim", *approved)
    save = lifecycle._save

    def lose_reply(*args):
        save(*args)
        raise OSError("lost retirement reply")

    with monkeypatch.context() as lost:
        lost.setattr(lifecycle, "_save", lose_reply)
        with pytest.raises(OSError, match="lost retirement reply"):
            run("advance", "--cancel", *approved)
    cancelled = dict(verified, phase="cancelled")
    assert run("advance", "--cancel") == run("advance") == cancelled
    assert run("verify", "--phase", "cancelled") == cancelled
    for flags in (("--reclaim",), ("--reclaim", "--dry-run")):
        with pytest.raises(ValueError, match="retirement was cancelled"):
            run("advance", *flags)
    with pytest.raises(ValueError, match="missing completed retirement"):
        lifecycle.completed_retirement(
            plan,
            checkpoint,
            operator_secret=(tmp_path / "secret").read_bytes(),
            store=managed.store_identity(root, None),
        )
    assert not removals and files[0].read_bytes() == b"retained"
    table.reclaim_retired_file.assert_not_called()
    # A future retirement needs a fresh verification and a separate decision.
    cancelled_path = checkpoint
    detached = tmp_path / "other-state"
    detached.mkdir()
    opened = sys.modules["antfly_embedded"].open
    opened.reset_mock()
    # A saved verified receipt cannot move to another checkpoint name or
    # to a different lock directory after the original was cancelled.
    for checkpoint in (state / "copied", detached / cancelled_path.name):
        checkpoint.write_bytes(original)
        checkpoint.chmod(0o600)
        for flags in (("--dry-run",), ()):
            with pytest.raises(ValueError, match="checkpoint location changed"):
                run("advance", "--reclaim", *flags)
        assert checkpoint.read_bytes() == original
    # An authenticated but unbound intermediate receipt also cannot resume.
    unbound = dict(verified)
    unbound.pop("checkpoint_location_sha256")
    checkpoint.write_bytes(
        lifecycle._checkpoint_bytes(unbound, (tmp_path / "secret").read_bytes())
    )
    with pytest.raises(ValueError, match="checkpoint location changed"):
        run("advance", "--reclaim")
    opened.assert_not_called()
    checkpoint = state / "separate-release"
    assert run("advance")["phase"] == "verified"
    assert not removals
    # Even independently verified operations on the same store and file
    # need their own decision. The previous approval cannot remove it.
    approval.write_text(json.dumps(old_reclaim))
    opened.reset_mock()
    with pytest.raises(ValueError, match="differs from approved preview"):
        run("advance", "--reclaim", *approved)
    opened.assert_not_called()
    assert not removals
    approval.write_text(json.dumps(run("advance", "--dry-run", "--reclaim")))
    assert run("advance", "--reclaim", *approved)["phase"] == "complete"
    assert removals == [files[0]]
    # Completed removal evidence remains portable for read-only inventory.
    evidence = detached / "completed"
    evidence.write_bytes(checkpoint.read_bytes())
    evidence.chmod(0o600)
    assert (
        lifecycle.completed_retirement(
            plan,
            evidence,
            operator_secret=(tmp_path / "secret").read_bytes(),
            store=managed.store_identity(root, None),
        )
        == verified["plan_sha256"]
    )
    checkpoint = cancelled_path
    with pytest.raises(ValueError, match="missing predecessor"):
        run("verify", "--phase", "cancelled")


@pytest.mark.parametrize("phase", ["planned", "verified"])
@pytest.mark.parametrize("origin", ["standalone", "other_fleet"])
def test_fleet_retirement_only_recovers_its_own_member_reply(
    tmp_path, monkeypatch, phase, origin
):
    from recovery import lifecycle, managed

    call, plan, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch
    )
    rollout = call()
    assert rollout["cursor"] == 1
    control = state / "fleet.json"
    before = control.read_bytes()
    second = state / "members/1.json"
    save = lifecycle._save

    def interrupt(path, directory, progress, *args):
        result = save(path, directory, progress, *args)
        if path == second and progress["phase"] == phase:
            raise OSError("lost retirement reply")
        return result

    with monkeypatch.context() as lost:
        lost.setattr(lifecycle, "_save", interrupt)
        with pytest.raises(OSError, match="lost retirement reply"):
            call()
    original = second.read_bytes()
    secret = (tmp_path / "secret").read_bytes()
    authority = dict(
        operator_secret=secret,
        store=managed.store_identity(tmp_path / "right", None),
    )
    # The plan, store, dependency set and operator can all match. Neither a
    # standalone approval nor another fleet's member belongs to this cursor.
    swapped = json.loads(original)
    del swapped["tag"]
    swapped.pop("fleet_sha256", None)
    if origin == "other_fleet":
        swapped["fleet_sha256"] = "cc" * 32
    second.write_bytes(lifecycle._checkpoint_bytes(swapped, secret))
    af = sys.modules["antfly_embedded"]
    af.open.reset_mock()
    for flags in (("--dry-run",), ()):
        with pytest.raises(ValueError, match="original fleet"):
            call(*flags)
        assert control.read_bytes() == before
    af.open.assert_not_called()
    second.write_bytes(original)
    if phase == "planned":
        # A single-store retry cannot supersede an interrupted fleet intent.
        with pytest.raises(ValueError, match="original fleet"):
            lifecycle.pin_for_open(plan, second, **authority)
    assert call()["phase"] == "verifying"
    assert call()["phase"] == "verified"
    assert call("--cancel")["phase"] == "cancelling"
    assert call("--cancel")["phase"] == "cancelled"
    assert not removals and all(path.exists() for path in files)
    for table in (left, right):
        table.reclaim_retired_file.assert_not_called()


@pytest.mark.parametrize(
    "boundary", ["intent", "member", "terminal", "peer_reclaim", "peer_change"]
)
def test_fleet_cancel_verified_retirement(tmp_path, monkeypatch, boundary):
    from recovery import lifecycle, managed

    call, plan, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch, version="de" * 16
    )
    first, second = (state / "members" / f"{index}.json" for index in (0, 1))
    cursor = state / "fleet.json"
    with pytest.raises(ValueError, match="before any reclaim intent"):
        call("--cancel")
    assert not list(state.iterdir())
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    with pytest.raises(ValueError, match="before any reclaim intent"):
        call("--dry-run", "--cancel")
    verified = call()
    assert verified["phase"] == "verified"
    preview = call("--dry-run", "--cancel")
    assert preview["requested_action"] == "cancel"
    approval = tmp_path / "approval"
    approved = ("--expect-progress", str(approval))
    approval.write_text(json.dumps(call("--dry-run", "--reclaim")))
    with pytest.raises(ValueError, match="differs from approved"):
        call("--cancel", *approved)
    approval.write_text(json.dumps(preview))

    def check_retained():
        assert not removals
        assert [path.read_bytes() for path in files] == [b"retained"] * 2
        for table in (left, right):
            table.reclaim_retired_file.assert_not_called()

    def replace_peer(**changes):
        receipt = json.loads(second.read_bytes())
        del receipt["tag"]
        second.write_bytes(
            lifecycle._checkpoint_bytes(
                dict(receipt, **changes), (tmp_path / "secret").read_bytes()
            )
        )

    if boundary == "peer_reclaim":
        before = cursor.read_bytes()
        replace_peer(phase="reclaiming")
        with pytest.raises(ValueError, match="member checkpoint regressed"):
            call("--cancel", *approved)
        assert cursor.read_bytes() == before
        check_retained()
        return

    save = lifecycle._save

    def crash(path, directory, progress, *args):
        result = save(path, directory, progress, *args)
        if (
            (boundary == "intent" and path == cursor and progress["cursor"] == 0)
            or (boundary == "member" and path == first)
            or (
                boundary == "terminal"
                and path == cursor
                and progress["phase"] == "cancelled"
            )
        ):
            raise OSError("lost cancellation reply")
        return result

    if boundary in {"intent", "member"}:
        with monkeypatch.context() as lost:
            lost.setattr(lifecycle, "_save", crash)
            with pytest.raises(OSError, match="lost cancellation reply"):
                call("--cancel", *approved)
        preview = call("--dry-run", "--cancel")
        assert preview["phase"] == "cancelling" and preview["cursor"] == 0
        assert preview["targets"][0]["progress"]["phase"] == (
            "cancelled" if boundary == "member" else "verified"
        )
        with pytest.raises(ValueError, match="differs from approved"):
            call("--cancel", *approved)
        pending = call("--cancel")
    else:
        pending = call("--cancel", *approved)
    assert pending["phase"] == "cancelling" and pending["cursor"] == 1
    assert pending["receipts_sha256"] == verified["receipts_sha256"]
    assert json.loads(first.read_bytes())["phase"] == "cancelled"
    # The suffix still has a verified receipt. Even with its own operator
    # secret a single-store command cannot reclaim or cancel it in isolation.
    store = managed.store_identity(tmp_path / "right", None)
    authority = dict(operator_secret=(tmp_path / "secret").read_bytes(), store=store)
    for action in (dict(cancel=True), dict(reclaim=True)):
        with pytest.raises(ValueError, match="original fleet"):
            lifecycle.pin_for_open(plan, second, **authority, **action)
        with pytest.raises(ValueError, match="original fleet"):
            advance(None, plan, second, **authority, **action)
    for flags in ((), ("--reclaim",)):
        with pytest.raises(ValueError, match="explicit fleet cancellation"):
            call(*flags)
    if boundary == "peer_change":
        replace_peer(active_dependencies_sha256="ff" * 32)
        with pytest.raises(ValueError, match="member receipts changed"):
            call("--cancel")
        check_retained()
        return

    if boundary == "terminal":
        with monkeypatch.context() as lost:
            lost.setattr(lifecycle, "_save", crash)
            with pytest.raises(OSError, match="lost cancellation reply"):
                call("--cancel")
    result = call("--cancel")
    assert result["phase"] == "cancelled" and result["cursor"] == 2
    assert result["receipts_sha256"] == verified["receipts_sha256"]
    assert call("--verify-phase", "cancelled")["verified_members"] == 2
    assert call()["phase"] == "cancelled"
    with pytest.raises(ValueError, match="cancelled fleet retirement"):
        call("--reclaim")
    for path in (first, second):
        assert json.loads(path.read_bytes())["phase"] == "cancelled"
    check_retained()
    files[1].unlink()
    with pytest.raises(ValueError, match="missing predecessor"):
        call("--verify-phase", "cancelled")


def test_fleet_reclaim_preserves_verified_dependencies(tmp_path, monkeypatch):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    plan = dict(
        operation="retire",
        table="docs",
        expected_file_id="ab" * 16,
        version=None,
        envelope_sha256="cd" * 32,
    )
    (tmp_path / "rotate").write_text(json.dumps(plan))

    def step(member, *, checkpoint_pin, reclaim=False, **kwargs):
        # Simulate a receipt issued by this fleet with only the dependency
        # digest changing at reclaim. Foreign receipts fail during admission.
        assert checkpoint_pin.fleet_sha256
        return publish_member_receipt(
            member,
            checkpoint_pin,
            phase="complete" if reclaim else "verified",
            fleet_sha256=checkpoint_pin.fleet_sha256,
            active_dependencies_sha256=("cd" if reclaim else "ab") * 32,
        )

    monkeypatch.setattr(managed_fleet.Member, "step", step)
    monkeypatch.setattr(managed_fleet.Member, "verify", Mock())
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    verified = call()
    assert verified["phase"] == "verified"
    with pytest.raises(ValueError, match="fleet reclaim changed verified dependencies"):
        call("--reclaim")
    intent = json.loads((state / "fleet.json").read_bytes())
    assert intent["phase"] == "reclaiming" and intent["cursor"] == 0
    assert intent["receipts_sha256"] == verified["receipts_sha256"]
    with pytest.raises(ValueError, match="published fleet member receipts changed"):
        call("--dry-run", "--reclaim")


@pytest.mark.parametrize("phase", ["verifying", "complete"])
def test_fleet_pins_all_recovery_receipts_before_first_cold_check(
    tmp_path, monkeypatch, phase
):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    control = dict(
        version=1,
        operation="fleet",
        plan_sha256=call("--dry-run")["plan_sha256"],
        phase=phase,
        cursor=2,
        pending=False,
    )
    path = state / "fleet.json"
    (state / "members").mkdir(mode=0o700)
    later = state / "members/1.json"
    for i, store in enumerate(("left", "right")):
        fleet_receipt(
            tmp_path,
            store,
            state / f"members/{i}.json",
            fleet_sha256=control["plan_sha256"],
            phase="complete",
            rows=4,
            file_id="cd" * 16,
        )
    control["receipts_sha256"] = published_receipts(state, 2)
    path.write_bytes(
        lifecycle._checkpoint_bytes(control, (tmp_path / "secret").read_bytes())
    )
    path.chmod(0o600)
    original = path.read_bytes()

    def swap(member, **kwargs):
        if member.checkpoint != later:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(later.read_bytes())
            replacement.chmod(0o600)
            replacement.replace(later)
        kwargs["check_current"]()
        return {"phase": "complete"}

    monkeypatch.setattr(managed_fleet.Member, "step", swap)
    with pytest.raises(ValueError, match="fleet member checkpoint changed"):
        call()
    assert path.read_bytes() == original

    # Even a read-only retry must check the coordinator after the final
    # member returns, when there is no following publication to guard it.
    def replace_control(member, **kwargs):
        kwargs["check_current"]()
        if member.checkpoint == later:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(original)
            replacement.chmod(0o600)
            replacement.replace(path)
        return {"phase": "complete"}

    monkeypatch.setattr(managed_fleet.Member, "step", replace_control)
    with pytest.raises(ValueError, match="lifecycle checkpoint changed"):
        call()


@pytest.mark.parametrize("removed", [False, True, 1, None])
def test_retirement_requires_native_result_to_match_preflight(tmp_path, removed):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    plan = dict(
        operation="retire",
        table="docs",
        expected_file_id="cc" * 16,
        version=None,
        envelope_sha256="ee" * 32,
    )
    db = Mock()
    table = db.protected_table.return_value
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
    # Only a retry with durable removal intent may already be absent.
    missing = removed is True
    retired = dict(
        role="retired", version=None, presence="missing" if missing else "file"
    )
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version="aa" * 16, presence="file"),
            retired,
        ]
    )
    table.policy.return_value = dict(
        retired_generations=dict(
            files=[dict(version=None, keys=dict(file_envelope_sha256=[238] * 32))]
        )
    )

    state = lifecycle._initial(plan, "retire", None, checkpoint=path)
    state["phase"] = "reclaiming" if missing else "verified"
    state["active_dependencies_sha256"] = canonical_json_sha256(
        table.key_dependencies.return_value
    )
    path.write_bytes(lifecycle._checkpoint_bytes(state, secret))
    path.chmod(0o600)

    def remove(*args, **kwargs):
        retired["presence"] = "missing"
        return removed

    table.reclaim_retired_file.side_effect = remove
    with pytest.raises(ValueError, match="reclaim outcome"):
        advance(db, plan, path, operator_secret=secret, reclaim=True)
    assert json.loads(path.read_text())["phase"] == "reclaiming"

    # A retry confirms durable absence through the native directory sync.
    table.reclaim_retired_file.side_effect = None
    table.reclaim_retired_file.return_value = False
    assert (
        advance(db, plan, path, operator_secret=secret, reclaim=True)["phase"]
        == "complete"
    )


@pytest.mark.parametrize(
    "fault",
    [
        "plan",
        "store",
        "operation",
        "phase",
        "rows",
        "regression",
        "terminal",
        "successor",
    ],
)
def test_rejected_publication_keeps_last_resumable_cursor(tmp_path, fault):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "rotation"
    initial = lifecycle._initial(rotation(), "rotate", "left", checkpoint=path)
    state = dict(initial, phase="copying", rows=4, file_id="cc" * 16)
    if fault == "terminal":
        state.update(
            phase="complete", file_id="cc" * 16, active_dependencies_sha256="ab" * 32
        )
    path.write_bytes(lifecycle._checkpoint_bytes(state, secret))
    path.chmod(0o600)
    old = path.stat(), path.read_bytes()
    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        cursor = lifecycle.LockedCheckpoint(path, directory, secret, initial)
        invalid = dict(initial, phase="copying", rows=6, file_id="cc" * 16)
        invalid.update(
            {
                "plan": dict(plan_sha256="ff" * 32),
                "store": dict(store="aa" * 32),
                "operation": dict(operation="migrate"),
                # Completion cannot skip the verified successor receipt.
                "phase": dict(phase="complete", active_dependencies_sha256="ab" * 32),
                "rows": dict(rows=True),
                "regression": dict(rows=2),
                "successor": dict(file_id="dd" * 16),
                "terminal": {},
            }[fault]
        )
        with pytest.raises(ValueError):
            cursor.save(invalid)
        assert path.read_bytes() == old[1]
        assert os.path.samestat(path.stat(), old[0])
        assert (
            lifecycle.LockedCheckpoint(path, directory, secret, initial).state == state
        )
        if fault != "terminal":
            assert cursor.save(dict(state, rows=6))["rows"] == 6
    finally:
        os.close(directory)


def test_migration_checkpoint_covers_exact_schema_sent_to_native(tmp_path):
    db = Mock()
    plan = dict(
        operation="migrate",
        table="docs",
        source=str(tmp_path / "source"),
        source_sha256="ea" * 32,
        schema={"managed_encryption": {"field_key_id": "approved"}},
    )
    Path(plan["source"]).write_bytes(b"fixture")
    path = tmp_path / "migration"
    secret = secrets.token_bytes(32)
    approved = advance(db, plan, path, operator_secret=secret, dry_run=True)

    def reopen(name):
        plan["schema"]["managed_encryption"]["field_key_id"] = "different"

    db.protected_table.side_effect = reopen
    db.migrate_plaintext_table.return_value = dict(
        source_sha256=plan["source_sha256"], file_id="cc" * 16, rows=2
    )
    db.pending_plaintext_migrations.return_value = [
        dict(
            db.migrate_plaintext_table.return_value,
            table="docs",
            table_id=4,
            stage_id="af" * 16,
            state="verified",
            file_sha256="ef" * 32,
        )
    ]
    _sealed_import(db, db.migrate_plaintext_table.return_value)
    result = advance(db, plan, path, operator_secret=secret)
    assert result["plan_sha256"] == approved["plan_sha256"]
    assert db.migrate_plaintext_table.call_args.args[1] == {
        "managed_encryption": {"field_key_id": "approved"}
    }


@pytest.fixture
def interrupted_migration(tmp_path):
    plan = dict(
        operation="migrate",
        table="docs",
        source=str(tmp_path / "offline.afb"),
        source_sha256="aa" * 32,
        schema={"storage_mode": "protected_document"},
    )
    Path(plan["source"]).write_bytes(b"source")
    path = tmp_path / "copy"
    secret = secrets.token_bytes(32)
    db = Mock()
    db.list_tables.return_value = ["default"]
    job = dict(
        table=plan["table"],
        table_id=9,
        stage_id="92" * 16,
        file_id="ba" * 16,
        source_sha256=plan["source_sha256"],
        file_sha256=None,
        state="copying",
        rows=0,
    )
    db.pending_plaintext_migrations.return_value = [job]
    db.migrate_plaintext_table.side_effect = OSError("copy interrupted")

    def step(**kwargs):
        return advance(db, plan, path, operator_secret=secret, **kwargs)

    with pytest.raises(OSError, match="copy interrupted"):
        step()
    Path(plan["source"]).unlink()
    return step, path, job, db


@pytest.mark.parametrize(
    "fault",
    [
        "no_intent",
        "absent",
        "published",
        "verified",
        "digest",
        "source",
        "file_id",
        "table",
        "table_id",
        "default_id",
        "exhausted_id",
        "duplicate",
        "changed_before_cleanup",
        "stage_changed_before_cleanup",
        "controller_owned",
    ],
)
def test_cancel_copy_requires_exact_unverified_reservation(
    interrupted_migration, fault
):
    step, path, job, db = interrupted_migration
    action = dict(cancel=True, copy_file_id=job["file_id"])
    old = path.read_bytes()
    if fault == "no_intent":
        path.unlink()
    elif fault == "absent":
        db.pending_plaintext_migrations.return_value = []
    elif fault == "published":
        db.list_tables.return_value.append("docs")
    elif fault == "duplicate":
        db.pending_plaintext_migrations.return_value.append(
            dict(job, file_id="cd" * 16)
        )
    elif fault in {"changed_before_cleanup", "stage_changed_before_cleanup"}:
        change = (
            dict(table_id=10)
            if fault == "changed_before_cleanup"
            else dict(stage_id="e1" * 16)
        )
        db.pending_plaintext_migrations.side_effect = [[job], [dict(job, **change)]]
    else:
        job.update(
            {
                "verified": {"state": "verified"},
                "controller_owned": {"operation_id": "de" * 16},
                "digest": {"file_sha256": "ee" * 32},
                "source": {"source_sha256": "bb" * 32},
                "file_id": {"file_id": "cd" * 16},
                "table": {"table": "other"},
                "table_id": {"table_id": True},
                "default_id": {"table_id": 1},
                "exhausted_id": {"table_id": 2**64 - 1},
            }[fault]
        )
    with pytest.raises(ValueError):
        step(**action)
    db.cancel_plaintext_copy.assert_not_called()
    if fault == "no_intent":
        assert not path.exists()
    elif fault in {"changed_before_cleanup", "stage_changed_before_cleanup"}:
        assert step(dry_run=True, **action)["phase"] == "cancelling"
    else:
        assert path.read_bytes() == old


def test_cancel_copy_lost_reply_keeps_private_stage_absent(
    tmp_path, interrupted_migration
):
    from recovery.managed import StorePin

    step, path, job, db = interrupted_migration
    root = tmp_path / "store"
    tables = root / "embedded/tables"
    tables.mkdir(parents=True)
    stage = tables / (".antfly-protected-" + job["stage_id"])
    stage.mkdir(mode=0o700)
    payload = stage / "table.aflite"
    payload.write_bytes(b"orphan")

    def resume():
        store = StorePin(root, None, migration=True)
        return step(
            cancel=True,
            copy_file_id=job["file_id"],
            check_current=store.check,
            pin_stage=store.pin_stage,
            pin_predecessor=store.pin_predecessor,
        )

    def lose_reply(*args, **kwargs):
        db.pending_plaintext_migrations.return_value = []
        raise OSError("interrupted")

    db.cancel_plaintext_copy.side_effect = lose_reply
    with pytest.raises(OSError, match="interrupted"):
        resume()
    intent = path.read_bytes()
    assert json.loads(intent)["stage_id"] == job["stage_id"]
    # An empty native inventory alone cannot confirm physical cleanup.
    with pytest.raises(ValueError, match="migration stage"):
        resume()
    assert path.read_bytes() == intent and payload.read_bytes() == b"orphan"
    stage.rename(tmp_path / "isolated")
    cancelled = resume()
    assert cancelled["phase"] == "cancelled"
    assert resume() == cancelled
    (tmp_path / "isolated").rename(stage)
    with pytest.raises(ValueError, match="migration stage"):
        resume()
    db.cancel_plaintext_copy.assert_called_once()


def test_cancel_copy_retry_never_redispatches_a_completed_removal(
    interrupted_migration,
):
    step, path, job, db = interrupted_migration
    action = dict(cancel=True, copy_file_id=job["file_id"])
    for invalid in (None, "ff", "00" * 16, True):
        with pytest.raises(ValueError, match="--copy-file-id"):
            step(cancel=True, copy_file_id=invalid)
    with pytest.raises(ValueError, match="unexpected migration"):
        step(copy_file_id=job["file_id"])
    assert step(dry_run=True, **action)["requested_copy_file_id"] == job["file_id"]

    def lose_reply(table, *, file_id, operator_secret):
        assert table == job["table"] and file_id == job["file_id"]
        assert json.loads(path.read_bytes())["phase"] == "cancelling"
        db.pending_plaintext_migrations.return_value = []
        raise OSError("reply lost")

    db.cancel_plaintext_copy.side_effect = lose_reply
    with pytest.raises(OSError, match="reply lost"):
        step(**action)
    with pytest.raises(ValueError, match="explicit cancellation"):
        step()
    with pytest.raises(ValueError, match="matching interrupted"):
        step(cancel=True, copy_file_id="dd" * 16)
    cancelled = step(**action)
    assert cancelled["phase"] == "cancelled"
    assert cancelled["file_id"] == job["file_id"] and cancelled["table_id"] == 9
    assert step() == step(**action) == step(verify_phase="cancelled") == cancelled
    db.pending_plaintext_migrations.return_value = [job]
    with pytest.raises(ValueError, match="reappeared"):
        step()
    db.cancel_plaintext_copy.assert_called_once()
    db.migrate_plaintext_table.assert_called_once()


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires native library"
)
@pytest.mark.parametrize("fleet", [False, True], ids=["store", "fleet"])
def test_cancel_interrupted_release_copy_without_source(tmp_path, monkeypatch, fleet):
    import antfly_embedded as af
    import managed_lifecycle
    from recovery import lifecycle

    monkeypatch.syspath_prepend(
        Path(__file__).resolve().parents[1] / "py/packages/embedded/tests"
    )
    from test_protected_tables import (
        _column_schemas,
        _interrupt_copy,
        _migration_config,
        released_column_export,
    )

    campaign, _, state = mock_fleet(tmp_path)
    root = tmp_path / "left"
    source, digest = released_column_export(tmp_path)
    secret, options, _ = _migration_config(tmp_path)
    _, _, schema = _column_schemas()
    plan = dict(
        operation="migrate",
        table="reports",
        schema=schema,
        source=str(source),
        source_sha256=digest,
    )
    (tmp_path / "secret").write_bytes(secret)
    (tmp_path / "options").write_text(json.dumps(options))
    (tmp_path / "rotate").write_text(json.dumps(plan))

    def store(*args):
        return managed_lifecycle.run(
            [
                "--directory",
                str(root),
                "--options",
                str(tmp_path / "options"),
                "--operator-secret-file",
                str(tmp_path / "secret"),
                *args,
            ]
        )

    def step(*flags):
        if fleet:
            return campaign(*flags)
        return store(
            "advance",
            "--plan",
            str(tmp_path / "rotate"),
            "--checkpoint",
            str(state / "single"),
            *flags,
        )

    # Persist the coordinator's intent. Run its native import in a disposable
    # process so the test can interrupt the real released-column reader.
    with monkeypatch.context() as first:
        first.setattr(
            lifecycle, "_migrate", Mock(side_effect=OSError("stop before SDK"))
        )
        with pytest.raises(OSError, match="stop before SDK"):
            step()
    _interrupt_copy(
        root,
        source,
        digest,
        options,
        schema,
        secret,
        watch="import.aflite",
        growth=512 * 1024,
    )
    offline = source.rename(tmp_path / "offline.afb")
    (job,) = store("pending-migrations")["pending_migrations"]
    assert job["state"] == "copying" and job["source_sha256"] == digest
    flags = ("--cancel", "--copy-file-id", job["file_id"])
    preview = step("--dry-run", *flags)
    approval = tmp_path / "approved.json"
    approval.write_text(json.dumps(preview))
    with pytest.raises(ValueError, match="differs from approved"):
        step(
            "--expect-progress", str(approval), "--cancel", "--copy-file-id", "dd" * 16
        )
    (candidate,) = (root / "embedded/tables").glob(".antfly-protected-*/table.aflite")
    assert candidate.parent.name == ".antfly-protected-" + job["stage_id"]
    # Interrupt after the native unlink. A sibling outside the managed
    # inventory must survive. Reopening the same intent can finish cleanup.
    sibling = candidate.parent / "unexpected"
    sibling.write_bytes(b"preserve")
    with pytest.raises(af.errors.AntflyError):
        step("--expect-progress", str(approval), *flags)
    assert not candidate.exists()
    assert sibling.read_bytes() == b"preserve"
    assert store("pending-migrations")["pending_migrations"] == [
        dict(job, state="cancelling")
    ]
    with pytest.raises(ValueError, match="explicit cancellation"):
        step()
    sibling.rename(tmp_path / "preserved")
    # Lose either the member's publication or the fleet acknowledgement
    # after native cleanup committed. Both retries must only verify the cut.
    save = lifecycle.LockedCheckpoint.save

    def lose_receipt(self, progress, **kwargs):
        if (
            progress["phase"] == "cancelled"
            and (progress["operation"] == "fleet") == fleet
        ):
            raise OSError("lost cancellation receipt")
        return save(self, progress, **kwargs)

    with monkeypatch.context() as lost:
        lost.setattr(lifecycle.LockedCheckpoint, "save", lose_receipt)
        with pytest.raises(OSError, match="lost cancellation receipt"):
            step(*flags)
    assert store("pending-migrations")["pending_migrations"] == []
    monkeypatch.setattr(
        af.Database,
        "cancel_plaintext_copy",
        Mock(side_effect=AssertionError("repeated cleanup")),
    )
    result = step() if fleet else step(*flags)
    assert result["phase"] == "cancelled"
    receipt = result["step"] if fleet else result
    assert (
        receipt["file_id"] == job["file_id"] and receipt["table_id"] == job["table_id"]
    )
    assert step(*flags)["phase"] == "cancelled"
    if fleet:
        assert campaign("--verify-phase", "cancelled")["verified_members"] == 1
        assert not (state / "members/1.json").exists()
    else:
        assert (
            store(
                "verify",
                "--phase",
                "cancelled",
                "--plan",
                str(tmp_path / "rotate"),
                "--checkpoint",
                str(state / "single"),
            )
            == result
        )
    assert not candidate.parent.exists()
    candidate.parent.mkdir(mode=0o700)
    candidate.write_bytes(b"orphan")
    with pytest.raises(ValueError, match="migration stage"):
        step(*flags)
    assert candidate.read_bytes() == b"orphan"
    assert (
        not source.exists()
        and hashlib.sha256(offline.read_bytes()).hexdigest() == digest
    )


@pytest.mark.parametrize(
    "operation,phase,target",
    [
        ("retire", "planned", "reclaiming"),
        ("retire", "verified", "verified"),
        ("rotate", "cancelling", "cancelling"),
        ("retire", "verified", "complete"),
        ("retire", "planned", "cancelled"),
        ("retire", "reclaiming", "cancelled"),
        ("retire", "cancelled", "reclaiming"),
        ("retire", "cancelled", "verified"),
        ("retire", "reclaiming", "verified"),
        ("recover", "complete", "planned"),
        ("migrate", "planned", "complete"),
        ("migrate", "planned", "cancelled"),
        ("migrate", "staged", "cancelling"),
        ("migrate", "cancelling", "staged"),
        ("rotate", "copying", "cancelled"),
        ("rotate", "cancelling", "complete"),
    ],
)
def test_member_cannot_skip_or_reverse_durable_intent(operation, phase, target):
    from recovery import lifecycle

    with pytest.raises(ValueError, match="checkpoint transition"):
        lifecycle._validate_transition(
            dict(operation=operation, phase=phase), dict(phase=target)
        )


@pytest.mark.parametrize(
    "change",
    [
        dict(file_id="cc" * 16),
        dict(rows=1),
        dict(staged_file_sha256="ab" * 32),
        dict(table_id=7),
        dict(stage_id="bf" * 16),
    ],
)
def test_staged_migration_must_preserve_file_and_count(change):
    from recovery import lifecycle

    staged = dict(
        operation="migrate",
        phase="staged",
        file_id="bb" * 16,
        rows=0,
        staged_file_sha256="cd" * 32,
        table_id=4,
        stage_id="af" * 16,
    )
    complete = dict(staged, phase="complete")
    lifecycle._validate_transition(staged, complete)
    with pytest.raises(ValueError, match="changed"):
        lifecycle._validate_transition(staged, dict(complete, **change))


@pytest.mark.parametrize(
    "kind,phase",
    [
        ("migrate", "complete"),
        ("rotate", "complete"),
        ("rotate", "cancelled"),
        ("recover", "complete"),
        ("retire", "verified"),
        ("retire", "complete"),
    ],
)
def test_managed_verify_rechecks_receipt_without_progress(
    tmp_path, monkeypatch, kind, phase
):
    import managed_lifecycle
    from recovery import lifecycle, managed

    directory = tmp_path / "db"
    (directory / "embedded/tables").mkdir(parents=True)
    secret = tmp_path / "secret"
    secret.write_bytes(secrets.token_bytes(32))
    secret.chmod(0o600)
    options = tmp_path / "options"
    options.write_text(json.dumps(dict(file_keyring="ring", field_keyring="ring")))
    (tmp_path / "ring").write_text("{}")
    plan_file = tmp_path / "plan"
    checkpoint = tmp_path / "checkpoint"
    active = "cc" * 16
    progress = {}
    if kind == "rotate":
        plan = rotation()
        if phase == "cancelled":
            active = plan["expected_file_id"]
            progress = dict(cancelled_version=None)
        else:
            progress = dict(file_id=active, rows=2)
    elif kind == "migrate":
        plan = dict(
            operation=kind,
            table="docs",
            schema={"name": "docs"},
            source="source.lite",
            source_sha256="ab" * 32,
        )
        progress = dict(
            file_id=active,
            rows=1,
            staged_file_sha256="ef" * 32,
            table_id=5,
            stage_id="af" * 16,
        )
    else:
        plan = dict(
            operation=kind,
            table="docs",
            expected_file_id=active,
            version=None,
            envelope_sha256="cd" * 32,
        )
    plan_file.write_text(json.dumps(plan))
    args = [
        "--directory",
        str(directory),
        "--operator-secret-file",
        str(secret),
        "--options",
        str(options),
        "verify",
        "--phase",
        phase,
        "--plan",
        str(plan_file),
        "--checkpoint",
        str(checkpoint),
    ]
    db = Mock()
    af = Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    table = db.protected_table.return_value
    db.list_tables.return_value = ["docs"]
    keys = dict(file_id=active, file_wrapping_key_id="new", field_wrapping_key_id="new")
    table.key_dependencies.return_value = keys
    table.file_inventory.return_value = dict(
        table_id=5,
        file_generations=[
            dict(role="active", presence="file", version=active),
            dict(
                role="retired",
                presence="missing"
                if (kind, phase) == ("retire", "complete")
                else "file",
                version=None,
            ),
        ],
    )
    table.policy.return_value = dict(
        policy=dict(table_id=5),
        retired_generations=dict(
            files=[dict(version=None, keys=dict(file_envelope_sha256=b"\xcd" * 32))]
        ),
    )
    if (kind, phase) == ("rotate", "complete"):
        table.policy.return_value["field_rekey"] = rotation_job(plan, active, rows=2)
        table.policy.return_value["retired_generations"]["files"] = [
            rotation_source(plan)
        ]
        (directory / "embedded/tables/5.aflite").write_bytes(b"retained")
    active_path = directory / f"embedded/tables/5-{active}.aflite"
    active_path.write_bytes(b"active")
    predecessor = directory / "embedded/tables/5.aflite"
    if kind == "recover" or phase == "verified":
        predecessor.write_bytes(b"retained")

    with pytest.raises(ValueError, match="unexpected lifecycle checkpoint phase"):
        managed_lifecycle.run(args)
    assert not checkpoint.exists()
    initial = lifecycle._initial(
        plan,
        kind,
        managed.store_identity(directory, None, migration=kind == "migrate"),
        checkpoint=checkpoint,
    )

    def write(state):
        checkpoint.write_bytes(lifecycle._checkpoint_bytes(state, secret.read_bytes()))
        checkpoint.chmod(0o600)

    write(initial)
    with pytest.raises(ValueError, match="unexpected lifecycle checkpoint phase"):
        managed_lifecycle.run(args)
    resume = [*args[:6], "advance", *args[9:]]
    preview = [*resume, "--dry-run"]
    checkpoint.write_text("{}")
    for command in (args, resume, preview):
        with pytest.raises(ValueError, match="unauthenticated"):
            managed_lifecycle.run(command)
    for field in ("store", "plan_sha256"):
        write(dict(initial, **{field: "00" * 32}))
        with pytest.raises(ValueError, match="lifecycle (store|plan) changed"):
            managed_lifecycle.run(resume)
    af.open.assert_not_called()
    state = dict(initial, phase=phase, **progress)
    state["active_dependencies_sha256"] = canonical_json_sha256(keys)
    write(state)
    tables = directory / ("embedded" if kind == "migrate" else "embedded/tables")
    tables.rename(tmp_path / "old_tables")
    tables.mkdir()
    for command in (args, resume, preview):
        with pytest.raises(ValueError, match="lifecycle store changed"):
            managed_lifecycle.run(command)
    af.open.assert_not_called()
    tables.rmdir()
    (tmp_path / "old_tables").rename(tables)
    before = checkpoint.stat()
    assert managed_lifecycle.run(preview) == state
    approval = tmp_path / "approval"
    approval.write_text(json.dumps(initial))
    with pytest.raises(ValueError, match="differs from approved preview"):
        managed_lifecycle.run([*resume, "--expect-progress", str(approval)])
    if phase == "verified":
        reclaim = managed_lifecycle.run([*preview, "--reclaim"])
        assert reclaim == dict(state, requested_action="reclaim")
        for approved, flags in ((state, ["--reclaim"]), (reclaim, [])):
            approval.write_text(json.dumps(approved))
            with pytest.raises(ValueError, match="differs from approved preview"):
                managed_lifecycle.run(
                    [*resume, "--expect-progress", str(approval), *flags]
                )
        table.reclaim_retired_file.assert_not_called()
    af.open.assert_not_called()
    assert managed_lifecycle.run(args) == state
    if kind == "recover" or phase == "verified":
        table.verify_retired_file.assert_called_once()
    if phase == "verified":
        assert managed_lifecycle.run(resume) == state
        assert table.verify_retired_file.call_count == 2
    from contextlib import contextmanager

    @contextmanager
    def swap_active_on_close(*args, **kwargs):
        yield db
        replacement = tmp_path / "new-active"
        replacement.write_bytes(active_path.read_bytes())
        replacement.replace(active_path)

    with monkeypatch.context() as patch:
        patch.setattr(af.open, "side_effect", swap_active_on_close)
        with pytest.raises(
            ValueError, match="managed active generation changed during close"
        ):
            managed_lifecycle.run(args)

    if kind in ("recover", "retire"):

        @contextmanager
        def change_on_close(*args, **kwargs):
            yield db
            predecessor.write_bytes(b"changed")

        with monkeypatch.context() as patch:
            patch.setattr(af.open, "side_effect", change_on_close)
            with pytest.raises(ValueError, match="managed predecessor changed"):
                managed_lifecycle.run(args)
        if kind == "retire" and phase == "complete":
            predecessor.unlink()
        else:
            predecessor.write_bytes(b"retained")
    keys["key_dependencies"] = {"field": {"envelope_sha256": "cd" * 32}}
    with pytest.raises(ValueError, match="active dependencies changed"):
        managed_lifecycle.run(args)
    del keys["key_dependencies"]
    keys["file_id"] = "dd" * 16
    if phase == "verified":
        with pytest.raises(ValueError, match="active file changed"):
            managed_lifecycle.run(resume)
    with pytest.raises(ValueError, match="active file changed"):
        managed_lifecycle.run(args)
    assert checkpoint.stat().st_mtime_ns == before.st_mtime_ns
    assert os.path.samestat(checkpoint.stat(), before)

    def swap(*args, **kwargs):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(checkpoint.read_bytes())
        replacement.chmod(0o600)
        replacement.replace(checkpoint)
        return nullcontext(db)

    af.open.side_effect = swap
    with pytest.raises(ValueError, match="checkpoint changed before resume"):
        managed_lifecycle.run(args)

    # A same-byte replacement while the preview reads its authority files
    # must not be reported as the cursor observed at admission.
    read_secret = managed_lifecycle.read_secret

    def swap_on_read(path):
        swap()
        return read_secret(path)

    monkeypatch.setattr(managed_lifecycle, "read_secret", swap_on_read)
    with pytest.raises(ValueError, match="checkpoint changed before resume"):
        managed_lifecycle.run(preview)
    table.rekey_field.assert_not_called()
    db.migrate_plaintext_table.assert_not_called()
    table.reclaim_retired_file.assert_not_called()


def test_fleet_cancellation_must_acknowledge_pending_copy(tmp_path):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "control"
    initial = dict(
        version=1, operation="fleet", plan_sha256="ab" * 32, phase="planned", cursor=0
    )
    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        cursor = lifecycle.LockedCheckpoint(
            path, directory, secret, initial, fleet=("rotate", 2)
        )
        cursor.save(initial)
        pending = cursor.save(
            dict(
                initial,
                phase="running",
                pending=True,
                pending_rows=2,
                pending_file_id="dd" * 16,
            )
        )
        before = path.read_bytes()
        cancelled = dict(
            initial, phase="cancelled", pending=False, cancelled_member=False
        )
        with pytest.raises(ValueError, match="pending fleet member"):
            cursor.save(cancelled)
        assert path.read_bytes() == before and cursor.state == pending
        saved = cursor.save(
            dict(cancelled, cancelled_member=True, receipts_sha256="ac" * 32)
        )
        assert lifecycle.confirmed_members(saved, 2) == 1
    finally:
        os.close(directory)


@pytest.mark.parametrize(
    "kind,phase,cursor,update",
    [
        ("recover", "running", 1, dict(cursor=3, phase="verifying")),
        ("rotate", "running", 1, dict(cursor=1)),
        ("rotate", "running", 1, dict(pending=True, pending_rows=3)),
        ("rotate", "running", 1, dict(pending=True, pending_rows=4)),
        (
            "rotate",
            "running",
            1,
            dict(pending=True, pending_rows=6, pending_file_id="cc" * 16),
        ),
        ("retire", "verifying", 3, dict(phase="complete")),
        ("retire", "verified", 0, dict(phase="reclaiming", cursor=1)),
        ("retire", "verified", 0, dict(phase="reclaiming", receipts_sha256="ad" * 32)),
        ("retire", "reclaiming", 1, dict(phase="verified", cursor=0)),
        ("retire", "reclaiming", 1, dict(phase="confirming", cursor=3)),
        ("recover", "complete", 3, dict(phase="running", cursor=1)),
        ("recover", "complete", 3, {}),
        ("retire", "verified", 0, {}),
    ],
)
def test_fleet_publication_preserves_last_valid_cursor(
    tmp_path, kind, phase, cursor, update
):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "control"
    initial = dict(
        version=1, operation="fleet", plan_sha256="ab" * 32, phase="planned", cursor=0
    )
    state = dict(initial, phase=phase, cursor=cursor, pending=False)
    state["receipts_sha256"] = "cc" * 32
    if update.get("pending"):
        state.update(pending=True, pending_rows=4, pending_file_id="dd" * 16)
    data = lifecycle._checkpoint_bytes(state, secret)
    path.write_bytes(data)
    path.chmod(0o600)
    original = path.stat()
    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        checkpoint = lifecycle.LockedCheckpoint(
            path, directory, secret, initial, fleet=(kind, 3)
        )
        with pytest.raises(ValueError):
            checkpoint.save(dict(state, **update))
        assert checkpoint.state == state
        assert path.read_bytes() == data
        assert os.path.samestat(path.stat(), original)
    finally:
        os.close(directory)


@pytest.mark.parametrize(
    "boundary", ["inventory", "verification", "approval", "between_steps"]
)
def test_recovery_rechecks_active_envelopes_before_reclaim(tmp_path, boundary):
    secret = secrets.token_bytes(32)
    db = Mock()
    table = db.protected_table.return_value
    path = tmp_path / "checkpoint"
    plan = dict(
        operation="retire",
        table="docs",
        expected_file_id="ab" * 16,
        version=None,
        envelope_sha256="ee" * 32,
    )
    active = dict(
        file_id=plan["expected_file_id"],
        key_dependencies={"file": {"envelope_sha256": "ad" * 32}},
    )
    table.key_dependencies.return_value = active
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version="ac" * 16, presence="file"),
            dict(role="retired", version=None, presence="file"),
        ]
    )
    table.policy.return_value = dict(
        retired_generations=dict(
            files=[dict(version=None, keys=dict(file_envelope_sha256=[238] * 32))]
        )
    )
    assert advance(db, plan, path, operator_secret=secret)["phase"] == "verified"
    checkpoint = path.read_bytes()
    rewrapped = dict(active, key_dependencies={"file": {"envelope_sha256": "ae" * 32}})

    def replace_active(*args, **kwargs):
        table.key_dependencies.return_value = rewrapped
        return table.file_inventory.return_value

    if boundary == "between_steps":
        replace_active()
    elif boundary == "inventory":
        table.file_inventory.side_effect = replace_active
    elif boundary == "verification":
        table.verify_retired_file.side_effect = replace_active
    with pytest.raises(
        ValueError, match="active dependencies changed|predecessor changed"
    ):
        advance(
            db,
            plan,
            path,
            operator_secret=secret,
            reclaim=True,
            before_reclaim=replace_active if boundary == "approval" else None,
        )
    table.reclaim_retired_file.assert_not_called()
    if boundary == "approval":
        assert json.loads(path.read_bytes())["phase"] == "reclaiming"
        with pytest.raises(ValueError, match="active dependencies changed"):
            advance(db, plan, path, operator_secret=secret, reclaim=True)
        table.reclaim_retired_file.assert_not_called()
    else:
        assert path.read_bytes() == checkpoint


def test_fleet_inventory_rechecks_physical_generations():
    from recovery import managed

    secret = secrets.token_bytes(32)
    table = Mock()
    table.policy.return_value = dict(policy=dict(table_id=1))
    current = dict(role="active", version=None, presence="file")
    table.file_inventory.side_effect = [
        dict(table_id=1, file_generations=[current]),
        dict(
            table_id=1,
            file_generations=[
                current,
                dict(role="untracked", version="ee" * 16, presence="file"),
            ],
        ),
    ]
    table.key_dependencies.return_value = dict(file_id="ab" * 16)
    with pytest.raises(ValueError, match="generation inventory changed"):
        managed._collect("docs", table, secret, {})


def test_fleet_inventory_rechecks_active_envelopes():
    from recovery import managed

    secret = secrets.token_bytes(32)
    table = Mock()
    table.policy.return_value = dict(policy=dict(table_id=1))
    table.file_inventory.return_value = dict(
        table_id=1,
        file_generations=[dict(role="active", version=None, presence="file")],
    )
    active = dict(file_id="ab" * 16, field_wrapping_key_id="old")
    table.key_dependencies.side_effect = [
        active,
        dict(active, field_wrapping_key_id="new"),
    ]
    with pytest.raises(ValueError, match="active dependencies changed"):
        managed._collect("docs", table, secret, {})


@pytest.mark.parametrize("fault", ["writer", "sync", "replace"])
def test_fleet_admits_durable_member_receipts_before_open(tmp_path, monkeypatch, fault):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    control = dict(
        version=1,
        operation="fleet",
        plan_sha256=call("--dry-run")["plan_sha256"],
        phase="running",
        cursor=0,
        pending=True,
        pending_rows=2,
        pending_file_id="dd" * 16,
    )
    path = state / "fleet.json"
    original = lifecycle._checkpoint_bytes(control, (tmp_path / "secret").read_bytes())
    path.write_bytes(original)
    path.chmod(0o600)
    child = state / "members"
    child.mkdir(mode=0o700)
    current = child / "0.json"
    # A lost reply left the active member one page ahead of the coordinator.
    step = Mock(
        return_value=fleet_receipt(tmp_path, "left", current, phase="copying", rows=4)
    )
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    sync = os.fsync

    def interrupt(fd):
        if os.path.samestat(os.fstat(fd), child.stat()):
            if fault == "sync":
                raise OSError("member directory sync interrupted")
            replacement = tmp_path / "replacement"
            replacement.write_bytes(current.read_bytes())
            replacement.chmod(0o600)
            replacement.replace(current)
        sync(fd)

    if fault == "writer":
        fd = os.open(child, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for flags in ((), ("--dry-run",)):
                with pytest.raises(BlockingIOError):
                    call(*flags)
        finally:
            os.close(fd)
    else:
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", interrupt)
            assert call("--dry-run")["targets"][0]["progress"]["rows"] == 4
            with pytest.raises(
                OSError if fault == "sync" else ValueError,
                match="member directory sync interrupted|fleet member checkpoint changed",
            ):
                call()
    step.assert_not_called()
    assert path.read_bytes() == original
    assert call()["pending_rows"] == 4
    step.assert_called_once()


@pytest.mark.parametrize("target", ["single", "active", "peer"])
@pytest.mark.parametrize(
    "fault", ["replace", "remove", "create_then_replace", "create"]
)
def test_migration_pins_table_mounts_for_entire_invocation(
    tmp_path, monkeypatch, target, fault
):
    import managed_lifecycle

    fleet, _, state = mock_fleet(tmp_path)
    source = tmp_path / "source"
    source.write_bytes(b"fixture")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    plan = tmp_path / "rotate"
    plan.write_text(
        json.dumps(
            dict(
                operation="migrate",
                table="docs",
                schema={"storage_mode": "protected_document"},
                source=str(source),
                source_sha256=digest,
            )
        )
    )
    tables = tmp_path / ("right" if target == "peer" else "left") / "embedded/tables"
    if fault in {"replace", "remove"}:
        tables.mkdir()

    checkpoint = state / "members/0.json" if target != "single" else state / "receipt"

    def call():
        if target != "single":
            return fleet()
        return managed_lifecycle.run(
            [
                "--directory",
                str(tmp_path / "left"),
                "--operator-secret-file",
                str(tmp_path / "secret"),
                "--options",
                str(tmp_path / "options"),
                "advance",
                "--plan",
                str(plan),
                "--checkpoint",
                str(checkpoint),
            ]
        )

    af = Mock()
    db = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)

    def open_store(*args, **kwargs):
        if fault.startswith("create"):
            tables.mkdir()
        return nullcontext(db)

    stage_id = "89" * 16

    def stage(*args, **kwargs):
        assert kwargs["stage_only"]
        if fault == "create":
            root = tmp_path / "left/embedded/tables" / (".antfly-protected-" + stage_id)
            root.mkdir(mode=0o700, parents=True)
            (root / "table.aflite").write_bytes(b"staged")
        else:
            tables.rename(tmp_path / "displaced")
            if fault != "remove":
                tables.mkdir()
        db.pending_plaintext_migrations.return_value[0]["operation_id"] = kwargs[
            "operation_id"
        ]
        return dict(rows=1, file_id="ab" * 16, source_sha256=digest, verified=True)

    af.open.side_effect = open_store
    db.pending_plaintext_migrations.return_value = [
        dict(
            table="docs",
            table_id=4,
            stage_id=stage_id,
            state="verified",
            file_sha256=hashlib.sha256(b"staged").hexdigest(),
            rows=1,
            file_id="ab" * 16,
            source_sha256=digest,
        )
    ]
    db.migrate_plaintext_table.side_effect = stage
    if fault == "create":
        result = call()
        assert result["phase"] == ("staged" if target == "single" else "running")
        assert json.loads(checkpoint.read_bytes())["phase"] == "staged"
        # The ephemeral mount must not become part of the durable plan.
        if target != "single":
            assert fleet("--dry-run")["pending_file_id"] == "ab" * 16
    else:
        with pytest.raises(ValueError, match="managed store changed"):
            call()
        assert json.loads(checkpoint.read_bytes())["phase"] == "planned"
        if target != "single":
            assert json.loads((state / "fleet.json").read_bytes())["phase"] == "planned"
    db.migrate_plaintext_table.assert_called_once()


@pytest.mark.parametrize("mount", ["directory", "fleet", "state", "directory_keyring"])
def test_fleet_rechecks_configured_mount_and_target_at_publication(
    tmp_path, monkeypatch, mount
):
    import managed_fleet

    call, rows, state = mock_fleet(tmp_path)
    alias = tmp_path / mount
    if mount == "directory":
        rows[1]["directory"] = mount
        alias.symlink_to("right", target_is_directory=True)
    elif mount == "fleet":
        alias.symlink_to("roster")
    elif mount == "state":
        state.rename(tmp_path / "cursor")
        state = tmp_path / "cursor"
        alias.symlink_to(state, target_is_directory=True)
    else:
        rows[1].update(directory_owner="right", directory_keyring=mount)
        original = tmp_path / "keys"
        original.mkdir()
        (original / "root").write_text("{}")
        alias.symlink_to(original / "root")

    def swap(**kwargs):
        alias.unlink()
        if mount == "directory":
            alias.symlink_to("left", target_is_directory=True)
        elif mount == "fleet":
            # Keep the original plan untouched and rebind only the mount.
            alias.write_bytes((tmp_path / "roster").read_bytes())
        elif mount == "state":
            alias.mkdir(mode=0o700)
        else:
            # The mount still names the same inode but its original resolved
            # target now holds a different file with identical bytes.
            moved = tmp_path / "moved"
            original.rename(moved)
            alias.symlink_to(moved / "root")
            original.mkdir()
            (original / "root").write_bytes(alias.read_bytes())
        return dict(phase="copying", rows=2)

    step = Mock(side_effect=swap)
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    with pytest.raises(
        ValueError, match="authority changed|store changed|directory changed"
    ):
        call()
    assert json.loads((state / "fleet.json").read_bytes())["phase"] == "planned"
    step.assert_called_once()


@pytest.mark.parametrize(
    "previous",
    [[], ["open"], ["open", "configure"], ["open", "configure", "advance", "close"]],
    ids=["before-open", "before-configure", "before-advance", "after-close"],
)
@pytest.mark.parametrize("replace", ["checkpoint", "parent"])
def test_offline_resume_rechecks_receipt_after_authority_scan(
    tmp_path, monkeypatch, previous, replace
):
    from contextlib import contextmanager
    from recovery import lifecycle

    parent = tmp_path / "state"
    parent.mkdir()
    path = parent / "operation.json"
    plan = rotation()
    store = {"directory": "fixture"}
    secret = secrets.token_bytes(32)
    saved = lifecycle._checkpoint_bytes(
        lifecycle._initial(plan, "rotate", store, checkpoint=path), secret
    )
    path.write_bytes(saved)
    path.chmod(0o600)
    db, af = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    calls = []

    @contextmanager
    def open_store(*args, **kwargs):
        calls.append("open")
        yield db
        calls.append("close")

    af.open.side_effect = open_store
    db.configure_protected_tables.side_effect = lambda *a, **k: calls.append(
        "configure"
    )
    monkeypatch.setattr(lifecycle, "advance", lambda *a, **k: calls.append("advance"))

    def check():
        if calls == previous:
            if replace == "parent":
                parent.rename(tmp_path / "old")
                parent.mkdir()
            copy = parent / "copy"
            copy.write_bytes(saved)
            copy.chmod(0o600)
            copy.replace(path)

    with pytest.raises(
        ValueError, match="checkpoint (directory )?changed before resume"
    ):
        lifecycle.advance_offline(
            tmp_path / "store",
            {},
            {},
            plan,
            path,
            operator_secret=secret,
            store=store,
            check_current=check,
        )
    assert calls == previous


def test_advance_requires_approved_cursor_before_reopening_store(tmp_path, monkeypatch):
    import managed_lifecycle

    directory = tmp_path / "db"
    (directory / "embedded/tables").mkdir(parents=True)
    secret = tmp_path / "secret"
    secret.write_bytes(secrets.token_bytes(32))
    secret.chmod(0o600)
    options = tmp_path / "options"
    options.write_text(json.dumps(dict(file_keyring="ring", field_keyring="ring")))
    (tmp_path / "ring").write_text("{}")
    plan = tmp_path / "plan"
    plan.write_text(json.dumps(rotation()))
    checkpoint = tmp_path / "checkpoint"
    approval = tmp_path / "approved.json"
    command = [
        "--directory",
        str(directory),
        "--operator-secret-file",
        str(secret),
        "--options",
        str(options),
        "advance",
        "--plan",
        str(plan),
        "--checkpoint",
        str(checkpoint),
    ]
    guarded = [*command, "--expect-progress", str(approval)]
    af = Mock()
    db = Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    page = db.protected_table.return_value.rekey_field
    pending_rotation(db.protected_table.return_value, directory)
    page.side_effect = [
        dict(
            rows_copied=rows,
            cancelled=False,
            complete=False,
            file_id=rotation()["expected_file_id"],
        )
        for rows in (2, 4)
    ]

    # A stale preview must fail before the first side effect, even with no
    # checkpoint on disk. Compare canonical JSON, including numeric types.
    preview = managed_lifecycle.run([*command, "--dry-run"])
    for change in (
        None,
        dict(store="00" * 32),
        dict(plan_sha256="00" * 32),
        dict(version=True),
    ):
        approval.write_text(
            json.dumps(None if change is None else dict(preview, **change))
        )
        with pytest.raises(ValueError, match="preview"):
            managed_lifecycle.run(guarded)
    af.open.assert_not_called()
    assert not checkpoint.exists()

    # Reading a saved approval can block while a configured state mount
    # changes. Never let that redirect the first intent into the data store.
    mount = tmp_path / "state"
    mount.symlink_to(tmp_path, target_is_directory=True)
    approval.write_text(json.dumps(preview))
    # The same directory through an alias shares a lock. A different
    # filename there still names a different operation before the first write.
    alias = [*command[:-1], str(mount / checkpoint.name)]
    assert managed_lifecycle.run([*alias, "--dry-run"]) == preview
    other = mount / "other-intent"
    with pytest.raises(ValueError, match="differs from approved preview"):
        managed_lifecycle.run(
            [*command[:-1], str(other), "--expect-progress", str(approval)]
        )
    assert not other.exists()
    read = managed_lifecycle.read_document

    def redirect(pins):
        data = read(pins)
        if pins[0][0] == approval:
            mount.unlink()
            mount.symlink_to(directory / "embedded/tables", target_is_directory=True)
        return data

    with monkeypatch.context() as patch:
        patch.setattr(managed_lifecycle, "read_document", redirect)
        with pytest.raises(ValueError, match="checkpoints outside the store"):
            managed_lifecycle.run(
                [
                    *command[:-1],
                    str(mount / "checkpoint"),
                    "--expect-progress",
                    str(approval),
                ]
            )
    af.open.assert_not_called()
    assert not (mount / "checkpoint").exists()

    for rows in (2, 4):
        cancel = managed_lifecycle.run([*command, "--dry-run", "--cancel"])
        assert cancel == dict(preview, requested_action="cancel")
        approval.write_text(json.dumps(cancel))
        with pytest.raises(ValueError, match="differs from approved preview"):
            managed_lifecycle.run(guarded)
        approval.write_text(json.dumps(preview, indent=2, sort_keys=True))
        with pytest.raises(ValueError, match="differs from approved preview"):
            managed_lifecycle.run([*guarded, "--cancel"])
        result = managed_lifecycle.run(guarded)
        assert result["phase"] == "copying" and result["rows"] == rows
        # The first retry carries an old phase. The second has the right
        # phase but an older row cursor. Neither can start another page.
        with pytest.raises(ValueError, match="differs from approved preview"):
            managed_lifecycle.run(guarded)
        preview = managed_lifecycle.run([*command, "--dry-run"])
        assert preview == result
    assert page.call_count == af.open.call_count == 2

    approval.write_text(json.dumps(preview))

    def change_approval(*args, **kwargs):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(approval.read_bytes())
        replacement.replace(approval)
        return nullcontext(db)

    af.open.side_effect = change_approval
    with pytest.raises(ValueError, match="authority changed"):
        managed_lifecycle.run(guarded)
    assert page.call_count == 2
    assert managed_lifecycle.run([*command, "--dry-run"]) == preview


@pytest.mark.parametrize("installed", [False, True])
def test_fleet_rewrap_lost_cancel_reply_pins_candidate(
    tmp_path, monkeypatch, rewrap_table, installed
):
    from contextlib import contextmanager

    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    secret = (tmp_path / "secret").read_bytes()
    table = rewrap_table
    plan = rewrap_plan(table, secret, "file", "new")
    (tmp_path / "rotate").write_text(json.dumps(plan))
    tables = tmp_path / "left/embedded/tables"
    tables.mkdir()
    (tables / "2.aflite").write_bytes(b"active")
    version = "ee" * 16
    candidate = tables / f"2-{version}.aflite"
    files = table.file_inventory.return_value["file_generations"]
    policy = table.policy.return_value
    db = Mock()
    db.protected_table.return_value = table
    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    af.open.return_value = nullcontext(db)

    def interrupt(
        scope, key, *, cancel=False, operator_secret, operation_id, timeout_ms, **kwargs
    ):
        assert 0 < timeout_ms <= 300_000
        assert (scope, key, operator_secret) == ("file", "new", secret)
        if not cancel:
            if installed:
                candidate.write_bytes(b"candidate")
            files.append(
                dict(
                    role="pending",
                    version=version,
                    presence="file" if installed else "missing",
                )
            )
            policy["file_rewrap"] = dict(
                operation_id=bytes.fromhex(operation_id),
                source_version=None,
                file_id=[171] * 16,
                published=False,
                successor=dict(version=[238] * 16, wrapping_key_id="new"),
            )
            raise OSError("lost copy reply")
        if installed:
            cancel_installed_rewrap(policy, files)
        else:
            del policy["file_rewrap"]
            files.pop()
        raise OSError("lost cancel reply")

    table.rewrap_key.side_effect = interrupt
    with pytest.raises(OSError, match="lost copy reply"):
        call()
    with pytest.raises(OSError, match="lost cancel reply"):
        call("--cancel")
    af.open.reset_mock()
    table.rewrap_key.reset_mock()
    approval = tmp_path / "approval"
    guarded = ("--expect-progress", str(approval), "--cancel")
    member = state / "members/0.json"
    intent = member.read_bytes()
    prior = (state / "fleet.json").read_bytes()
    preview = call("--dry-run", "--cancel")
    approval.write_text(json.dumps(preview))

    # The member can be ahead of its coordinator. A different valid intent
    # for the same plan and mount cannot reuse an approved cancellation.
    receipt = json.loads(intent)
    del receipt["tag"]
    for changed in (
        dict(receipt, rewrap_version="ef" * 16),
        dict(receipt, rewrap_presence="missing" if installed else "file"),
    ):
        member.write_bytes(lifecycle._checkpoint_bytes(changed, secret))
        with pytest.raises(ValueError, match="differs from approved preview"):
            call(*guarded)
        af.open.assert_not_called()
    member.write_bytes(intent)

    @contextmanager
    def change_on_close(*args, **kwargs):
        yield db
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"candidate")
        replacement.replace(candidate)

    # A retained copy can change inode without changing its catalog entry.
    # A reservation with no physical copy must stay absent through close.
    af.open.side_effect = change_on_close
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call(*guarded)
    assert (state / "fleet.json").read_bytes() == prior
    assert json.loads(member.read_bytes())["phase"] == "cancelled"
    af.open.side_effect = None
    if not installed:
        with pytest.raises(ValueError, match="managed predecessor changed"):
            call("--cancel")
        candidate.unlink()
    approval.write_text(json.dumps(call("--dry-run", "--cancel")))
    assert call(*guarded)["phase"] == "cancelled"
    result = call("--verify-phase", "cancelled")
    assert result["verified_members"] == 1
    progress = result["targets"][0]["progress"]
    assert progress["rewrap_version"] == version
    assert progress["rewrap_presence"] == ("file" if installed else "missing")
    if installed:
        # A subsequent native reclaim legitimately changes the observed
        # presence without changing the signed cancellation history.
        candidate.unlink()
        files[-1]["presence"] = "missing"
        assert call("--verify-phase", "cancelled") == result
    table.rewrap_key.assert_not_called()


@pytest.mark.parametrize("version", [None, "cc" * 16])
def test_fleet_rewrap_pins_predecessor_through_cold_reopen(
    tmp_path, monkeypatch, rewrap_table, version
):
    from copy import deepcopy

    call, members, state = mock_fleet(tmp_path)
    secret = (tmp_path / "secret").read_bytes()
    rewrap_table.file_inventory.return_value["file_generations"][0]["version"] = version
    plan = rewrap_plan(rewrap_table, secret, "file", "new")
    (tmp_path / "rotate").write_text(json.dumps(plan))
    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    stores = {}
    af.open.side_effect = lambda directory, **_: nullcontext(stores[directory])

    def prepare(directory):
        db = stores[directory] = Mock()
        table = db.protected_table.return_value = deepcopy(rewrap_table)
        tables = directory / "embedded/tables"
        tables.mkdir()
        source = tables / ("2.aflite" if version is None else f"2-{version}.aflite")
        source.write_bytes(b"source")

        def publish(*args, **kwargs):
            if kwargs["stage_only"]:
                (tables / f"2-{'ee' * 16}.aflite").write_bytes(b"successor")
                return stage_rewrap(table, kwargs)
            publish_rewrap(table, kwargs)
            return True

        table.rewrap_key.side_effect = publish
        return table, source

    (left, source), (right, _) = (
        prepare(tmp_path / row["directory"]) for row in members
    )
    # Each fenced active file is six bytes. Reserve another source length
    # before copying and the actual sealed size before admitting its peer.
    with pytest.raises(ValueError, match="exceeds byte limit"):
        call("--max-bytes", "11")
    left.rewrap_key.assert_not_called()
    assert call("--max-bytes", "15")["cursor"] == 1
    assert left.rewrap_key.call_args.kwargs["max_file_bytes"] == 9
    with pytest.raises(ValueError, match="exceeds byte limit"):
        call("--max-bytes", "26")
    right.rewrap_key.assert_not_called()
    assert call("--max-bytes", "30")["phase"] == "verifying"
    assert right.rewrap_key.call_args.kwargs["max_file_bytes"] == 9
    previous = (state / "fleet.json").read_bytes()

    replace_during_inventory_confirmation(left, source)
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call()
    assert (state / "fleet.json").read_bytes() == previous
    left.key_dependencies.side_effect = None

    def change_peer(**kwargs):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(source.read_bytes())
        replacement.replace(source)
        return right.key_dependencies.return_value

    right.key_dependencies.side_effect = change_peer
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call()
    assert (state / "fleet.json").read_bytes() == previous
    right.key_dependencies.side_effect = None
    retained = left.file_inventory.return_value["file_generations"][0]
    source.unlink()
    retained["presence"] = "missing"
    with pytest.raises(ValueError, match="rewrap predecessor"):
        call()
    assert (state / "fleet.json").read_bytes() == previous
    source.write_bytes(b"source")
    retained["presence"] = "file"
    assert call()["phase"] == "complete"
    complete = (state / "fleet.json").read_bytes()
    source.unlink()
    retained["presence"] = "missing"
    assert call("--verify-phase", "complete")["verified_members"] == 2
    assert call()["phase"] == "complete"

    def restore_source(**kwargs):
        source.write_bytes(b"source")
        return right.key_dependencies.return_value

    right.key_dependencies.side_effect = restore_source
    with pytest.raises(ValueError, match="managed predecessor changed"):
        call("--verify-phase", "complete")
    assert (state / "fleet.json").read_bytes() == complete
    assert left.rewrap_key.call_count == 2
    assert right.rewrap_key.call_count == 2


def test_fleet_approval_checks_member_ahead_of_coordinator(tmp_path, monkeypatch):
    import managed_fleet

    call, _, state = mock_fleet(tmp_path)
    approval = tmp_path / "approval"
    guarded = ("--expect-progress", str(approval))
    current = state / "members/0.json"
    initial = call("--dry-run")
    approval.write_text(json.dumps(dict(initial, cursor=1)))
    with pytest.raises(ValueError, match="differs from approved preview"):
        call(*guarded)
    assert not list(state.iterdir())

    def copy_page(**kwargs):
        rows = (step.call_count + 1) * 2
        return copy_receipt(tmp_path, "left", kwargs["checkpoint_pin"], rows)

    step = Mock(side_effect=copy_page)
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    approval.write_text(json.dumps(initial))
    assert call(*guarded)["pending_rows"] == 4
    approval.write_text(json.dumps(call("--dry-run")))
    prior = (state / "fleet.json").read_bytes()
    # Native progress committed and the member receipt landed before the
    # coordinator reply was lost. Its plan and cursor remain unchanged.
    fleet_receipt(tmp_path, "left", current, phase="copying", rows=5)
    with pytest.raises(ValueError, match="differs from approved preview"):
        call(*guarded)
    step.assert_called_once()
    assert (state / "fleet.json").read_bytes() == prior
    approval.write_text(json.dumps(call("--dry-run")))
    assert call(*guarded)["pending_rows"] == 6


def test_fleet_preview_binds_cancel_before_first_intent(tmp_path):
    call, _, state = mock_fleet(tmp_path)
    approval = tmp_path / "approval"
    guarded = ("--expect-progress", str(approval))
    ordinary = call("--dry-run")
    cancel = call("--dry-run", "--cancel")
    assert cancel == dict(ordinary, requested_action="cancel")
    for approved, flags in ((ordinary, ["--cancel"]), (cancel, [])):
        approval.write_text(json.dumps(approved))
        with pytest.raises(ValueError, match="differs from approved preview"):
            call(*guarded, *flags)
        assert not list(state.iterdir())
    result = call(*guarded, "--cancel")
    assert result["phase"] == "cancelled"
    assert "requested_action" not in result


def test_checkpoint_progress_is_isolated_from_callers(tmp_path):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "rotation"
    initial = lifecycle._initial(rotation(), "rotate", "left", checkpoint=path)
    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        cursor = lifecycle.LockedCheckpoint(path, directory, secret, initial)
        progress = dict(initial, phase="copying", rows=4, file_id="cc" * 16)
        initial["plan_sha256"] = "ff" * 32
        saved = cursor.save(progress, before_publish=lambda: progress.update(rows=1))
        assert saved["rows"] == 4
        for alias in (progress, saved, cursor.state):
            alias["rows"] = 1
            with pytest.raises(ValueError, match="rotation progress regressed"):
                cursor.save(dict(alias, rows=2))
            assert cursor.state["rows"] == 4
        assert (
            lifecycle.LockedCheckpoint(
                path,
                directory,
                secret,
                lifecycle._initial(rotation(), "rotate", "left", checkpoint=path),
            ).state
            == cursor.state
        )
    finally:
        os.close(directory)


def test_fleet_verification_requires_the_approved_terminal_cut(tmp_path, monkeypatch):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    step = Mock(side_effect=AssertionError("unexpected native operation"))
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    with pytest.raises(ValueError, match="unexpected fleet checkpoint phase"):
        call("--verify-phase", "complete")
    with pytest.raises(ValueError, match="invalid verification phase"):
        call("--verify-phase", "verified")
    assert not list(state.iterdir())

    pending = dict(
        version=1,
        operation="fleet",
        plan_sha256=call("--dry-run")["plan_sha256"],
        phase="verifying",
        cursor=2,
        pending=False,
    )
    path = state / "fleet.json"
    secret = (tmp_path / "secret").read_bytes()
    (state / "members").mkdir(mode=0o700)
    for i, store in enumerate(("left", "right")):
        fleet_receipt(
            tmp_path,
            store,
            state / f"members/{i}.json",
            fleet_sha256=pending["plan_sha256"],
            phase="complete",
            rows=3,
            file_id="cd" * 16,
        )
    pending["receipts_sha256"] = published_receipts(state, 2)
    path.write_bytes(lifecycle._checkpoint_bytes(pending, secret))
    path.chmod(0o600)
    approved = tmp_path / "approval"
    approved.write_text(json.dumps(call("--dry-run")))
    with pytest.raises(ValueError, match="unexpected fleet checkpoint phase"):
        call("--verify-phase", "complete")
    assert path.read_bytes() == lifecycle._checkpoint_bytes(pending, secret)
    path.write_bytes(
        lifecycle._checkpoint_bytes(dict(pending, phase="complete"), secret)
    )
    flags = ("--verify-phase", "complete", "--expect-progress", str(approved))
    with pytest.raises(ValueError, match="differs from approved preview"):
        call(*flags)
    step.assert_not_called()
    approved.write_text(json.dumps(call("--dry-run")))
    step.side_effect = None
    step.return_value = {"phase": "complete"}
    result = call(*flags)
    assert result["verified_members"] == step.call_count == 2
    assert all(c.kwargs["verify_phase"] == "complete" for c in step.call_args_list)


def test_fleet_verification_distinguishes_cancelled_and_untouched(
    tmp_path, monkeypatch
):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    control = dict(
        version=1,
        operation="fleet",
        plan_sha256=call("--dry-run")["plan_sha256"],
        phase="cancelled",
        cursor=1,
        pending=False,
        cancelled_member=False,
    )
    secret = (tmp_path / "secret").read_bytes()
    path = state / "fleet.json"
    (state / "members").mkdir(mode=0o700)
    fleet_receipt(
        tmp_path,
        "left",
        state / "members/0.json",
        fleet_sha256=control["plan_sha256"],
        phase="complete",
        rows=3,
        file_id="cd" * 16,
    )
    control["receipts_sha256"] = published_receipts(state, 1)
    path.write_bytes(lifecycle._checkpoint_bytes(control, secret))
    path.chmod(0o600)
    step = Mock(return_value={"phase": "complete"})
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    result = call("--verify-phase", "cancelled")
    assert result["verified_members"] == step.call_count == 1
    assert result["targets"][1]["progress"] is None
    assert step.call_args.kwargs["verify_phase"] == "complete"
    assert not (state / "members/1.json").exists()


def test_unpublished_checkpoint_stays_bound_to_lock_directory(tmp_path):
    from recovery.lifecycle import CheckpointPin

    parent = tmp_path / "receipts"
    parent.mkdir()
    pin = CheckpointPin(parent / "cursor")
    parent.rename(tmp_path / "detached")
    parent.mkdir()
    with pytest.raises(ValueError, match="checkpoint directory changed"):
        pin.check()


@pytest.mark.parametrize(
    "change",
    [
        dict(rows=5),
        dict(file_id="d1" * 16),
        dict(active_dependencies_sha256="aa" * 32),
    ],
)
def test_fleet_rechecks_confirmed_receipt_content_on_resume(
    tmp_path, monkeypatch, change
):
    import managed_fleet
    from recovery import lifecycle

    call, _, state = mock_fleet(tmp_path)
    current = state / "members/0.json"
    secret = (tmp_path / "secret").read_bytes()

    def complete(member, **kwargs):
        fleet_receipt(
            tmp_path, "left", current, phase="complete", rows=4, file_id="cc" * 16
        )
        kwargs["checkpoint_pin"].generation = lifecycle.CheckpointPin(
            current
        ).generation
        return member.progress()

    monkeypatch.setattr(managed_fleet.Member, "step", complete)
    assert call()["cursor"] == 1
    control = (state / "fleet.json").read_bytes()
    original = current.read_bytes()
    # Another signed receipt has the right plan, store and terminal phase.
    # Substitution must stop even a new preview before opening any store.
    receipt = json.loads(original)
    del receipt["tag"]
    current.write_bytes(lifecycle._checkpoint_bytes(dict(receipt, **change), secret))
    step = Mock(side_effect=AssertionError("unexpected native operation"))
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    for flags in (("--dry-run",), (), ("--cancel",)):
        with pytest.raises(ValueError, match="published fleet member receipts changed"):
            call(*flags)
    step.assert_not_called()
    assert (state / "fleet.json").read_bytes() == control
    current.write_bytes(original)
    assert call("--dry-run")["cursor"] == 1


@pytest.mark.parametrize("change", ["plan", "store", "secret", "cancel", "next_page"])
@pytest.mark.parametrize("offline", [False, True])
def test_approved_pin_only_admits_its_original_step(
    tmp_path, monkeypatch, change, offline
):
    from recovery import lifecycle

    db = Mock()
    af = Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    path = tmp_path / "checkpoint"
    plan = rotation()
    kwargs = dict(operator_secret=secrets.token_bytes(32), store={"id": "one"})
    preview = advance(None, plan, path, dry_run=True, **kwargs)
    pin = lifecycle.pin_for_open(plan, path, expected_progress=preview, **kwargs)

    def run():
        if offline:
            return lifecycle.advance_offline(
                tmp_path,
                {},
                {},
                plan,
                path,
                check_current=lambda: None,
                checkpoint_pin=pin,
                **kwargs,
            )
        return advance(db, plan, path, checkpoint_pin=pin, **kwargs)

    if change == "next_page":
        # A successful publisher updates the live pin for close checks.
        # That must not transfer approval to the next page.
        pending_rotation(db.protected_table.return_value)
        db.protected_table.return_value.rekey_field.side_effect = [
            dict(
                rows_copied=rows,
                cancelled=False,
                complete=False,
                file_id=plan["expected_file_id"],
            )
            for rows in (2, 4)
        ]
        assert run()["rows"] == 2
    elif change == "plan":
        plan["table"] = "other"
    elif change == "store":
        kwargs["store"]["id"] = "two"
    elif change == "secret":
        kwargs["operator_secret"] = secrets.token_bytes(32)
    elif change == "cancel":
        kwargs["cancel"] = True

    before = path.read_bytes() if path.exists() else None
    af.reset_mock()
    db.reset_mock()
    with pytest.raises(ValueError, match="lifecycle admission changed"):
        run()
    af.open.assert_not_called()
    assert not db.mock_calls
    assert (path.read_bytes() if path.exists() else None) == before


def test_observed_lifecycle_checkpoint_is_only_for_preview(tmp_path, monkeypatch):
    from recovery import lifecycle

    plan = rotation()
    path = tmp_path / "checkpoint"
    secret = secrets.token_bytes(32)
    store = {"id": "one"}
    kwargs = {"operator_secret": secret, "store": store}
    intent = dict(
        lifecycle._initial(plan, "rotate", store, checkpoint=path),
        phase="cancelling",
    )
    original = lifecycle._checkpoint_bytes(intent, secret)
    path.write_bytes(original)
    path.chmod(0o600)
    observed = lifecycle.CheckpointPin(path)
    assert advance(
        None, plan, path, dry_run=True, cancel=True, checkpoint_pin=observed, **kwargs
    ) == dict(intent, requested_action="cancel")

    # A dry-run pin records the file generation. It has never admitted a
    # resume action, even when the file has not changed since the preview.
    db, af = Mock(), Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    with pytest.raises(ValueError, match="lifecycle step was not admitted"):
        lifecycle.advance_offline(
            tmp_path,
            {},
            {},
            plan,
            path,
            check_current=lambda: None,
            checkpoint_pin=observed,
            **kwargs,
        )
    af.open.assert_not_called()
    with pytest.raises(ValueError, match="lifecycle step was not admitted"):
        advance(db, plan, path, checkpoint_pin=observed, **kwargs)
    assert not db.mock_calls
    assert path.read_bytes() == original


def verified_retirement_checkpoint(tmp_path):
    from recovery import lifecycle

    plan = {
        "operation": "retire",
        "table": "docs",
        "expected_file_id": "cc" * 16,
        "version": None,
        "envelope_sha256": "ee" * 32,
    }
    secret = secrets.token_bytes(32)
    path = tmp_path / "receipt"
    store = {"id": "one"}
    state = dict(
        lifecycle._initial(plan, "retire", store, checkpoint=path),
        phase="verified",
        active_dependencies_sha256="aa" * 32,
    )
    receipt = lifecycle._checkpoint_bytes(state, secret)
    path.write_bytes(receipt)
    path.chmod(0o600)
    return plan, path, secret, store, state, receipt


@pytest.mark.parametrize("action", ["cancel", "reclaim"])
def test_offline_verification_rejects_mutating_action_before_open(
    tmp_path, monkeypatch, action
):
    from recovery import lifecycle

    plan, path, secret, store, _, receipt = verified_retirement_checkpoint(tmp_path)
    af = Mock()
    af.open.return_value = nullcontext(Mock())
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    flags = {"operator_secret": secret, "store": store, action: True}
    with pytest.raises(ValueError, match="invalid verification phase"):
        lifecycle.pin_for_open(plan, path, phase="verified", **flags)
    with pytest.raises(ValueError, match="invalid verification phase"):
        lifecycle.advance_offline(
            tmp_path,
            {},
            {},
            plan,
            path,
            verify_phase="verified",
            check_current=lambda: None,
            **flags,
        )
    af.open.assert_not_called()
    assert path.read_bytes() == receipt


@pytest.mark.parametrize("verify_phase", [None, "verified"])
def test_verified_retirement_pin_cannot_authorize_unlink(tmp_path, verify_phase):
    from recovery import lifecycle

    plan, path, secret, store, state, receipt = verified_retirement_checkpoint(tmp_path)
    pin = lifecycle.pin_for_open(
        plan,
        path,
        operator_secret=secret,
        store=store,
        phase=verify_phase,
        expected_progress=state,
    )
    db = Mock()
    with pytest.raises(ValueError, match="lifecycle admission changed"):
        advance(
            db,
            plan,
            path,
            operator_secret=secret,
            store=store,
            checkpoint_pin=pin,
            reclaim=True,
        )
    assert not db.mock_calls
    assert path.read_bytes() == receipt


def managed_operation_fixture(tmp_path, monkeypatch, relational):
    """Same released-column export and document source for each CLI."""
    from types import SimpleNamespace
    import antfly_embedded as af

    monkeypatch.syspath_prepend(
        Path(__file__).resolve().parents[1] / "py/packages/embedded/tests"
    )
    from test_protected_tables import _column_schemas, released_column_export

    secret = secrets.token_bytes(32)
    options = dict(database="main", issuer="hospital", auth_revision=7, catalog_epoch=4)
    for role in ("file", "field", "directory"):
        path = tmp_path / (role + ".json")
        with os.fdopen(
            os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
        ) as stream:
            json.dump(
                dict(
                    active="old",
                    keys=[
                        dict(id=i, key=secrets.token_hex(32)) for i in ("old", "new")
                    ],
                ),
                stream,
            )
        if role == "directory":
            mount = dict(directory_owner="node", directory_keyring=str(path))
        else:
            options[role + "_keyring"] = str(path)
    if relational:
        source, digest = released_column_export(tmp_path)
        _, roles, schema = _column_schemas()
        count, batch = 1025, 128
    else:
        count, batch = 5, 2
        roles = ["r", "w", "d"]
        source = tmp_path / "source.aflite"
        with af.create(source, storage=af.Storage.LITE) as writer:
            writer.batch_json(
                {
                    "inserts": {
                        str(i): {"notes": f"treatment-{i}", "visits": i}
                        for i in range(count)
                    }
                }
            )
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        schema = dict(
            storage_mode="protected_document",
            managed_encryption=dict(
                field="notes", read_role="r", write_role="w", decrypt_role="d"
            ),
        )
    migrate = dict(
        operation="migrate",
        table="reports",
        source=str(source),
        source_sha256=digest,
        schema=schema,
    )
    root = tmp_path / "live"
    with af.open(root, storage=af.Storage.DIRECTORY, **mount) as db:
        db.create_table("ordinary", {})
    operator = tmp_path / "operator"
    operator.touch(mode=0o600)
    operator.write_bytes(secret)
    config = tmp_path / "options.json"
    config.write_text(json.dumps(options))
    return SimpleNamespace(
        secret=secret,
        options=options,
        mount=mount,
        roles=roles,
        migrate=migrate,
        count=count,
        batch=batch,
        root=root,
        operator=operator,
        config=config,
    )


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires native library"
)
@pytest.mark.parametrize(
    "relational", [False, True], ids=["document", "released-column"]
)
def test_native_lifecycle_resumes_after_lost_publication(
    tmp_path, monkeypatch, relational
):
    """Crash after the engine commits but before the coordinator records it."""
    import managed_lifecycle
    import antfly_embedded as af

    fixture = managed_operation_fixture(tmp_path, monkeypatch, relational)
    from test_protected_tables import _proof

    secret, options, mount, roles = (
        fixture.secret,
        fixture.options,
        fixture.mount,
        fixture.roles,
    )
    migrate, count, batch = fixture.migrate, fixture.count, fixture.batch
    root, operator, config = fixture.root, fixture.operator, fixture.config
    common = [
        "--directory",
        str(root),
        "--directory-owner",
        mount["directory_owner"],
        "--directory-keyring",
        mount["directory_keyring"],
        "--options",
        str(config),
        "--operator-secret-file",
        str(operator),
    ]

    def run(plan, stop=None, *, cancel=False, reclaim=False):
        name = plan.get("operation_id", plan["operation"]) + plan.get("scope", "")
        if plan["operation"] == "retire" and plan["version"] is not None:
            name += "-" + plan["version"]
        path = tmp_path / (name + ".checkpoint")
        spec = tmp_path / (name + ".plan")
        if not spec.exists():
            spec.write_text(json.dumps(plan))
        target = ["--plan", str(spec), "--checkpoint", str(path)]
        base = [*common, "advance", *target]
        if plan["operation"] == "migrate":
            base.extend(["--max-rows", str(2 * batch)])
        command = base + (["--cancel"] if cancel else ["--reclaim"] if reclaim else [])
        preview = managed_lifecycle.run([*command, "--dry-run"])
        approval = tmp_path / "preview.json"
        approval.write_text(json.dumps(preview))
        guarded = [*command, "--expect-progress", str(approval)]
        receipt = _run_managed_cli(guarded, stop=stop)
        if stop:
            resumed = managed_lifecycle.run([*command, "--dry-run"])
            if cancel or reclaim:
                # An irreversible action needs its original explicit flag and
                # approval for the new durable intent after losing the reply.
                with pytest.raises(ValueError, match="explicit .* required to resume"):
                    managed_lifecycle.run([*base, "--dry-run"])
                with pytest.raises(ValueError, match="differs from approved preview"):
                    managed_lifecycle.run(guarded)
            return resumed
        if cancel or reclaim:
            before = path.stat()
            verified = managed_lifecycle.run(
                [*common, "verify", *target, "--phase", receipt["phase"]]
            )
            assert verified == receipt
            assert os.path.samestat(before, path.stat())
        return receipt

    assert run(migrate, "copying")["phase"] == "planned"
    copied = 0
    while count - copied > 2 * batch:
        page = run(migrate)
        assert page["phase"] == "copying" and page["rows"] == copied + 2 * batch
        copied = page["rows"]
    interrupted = run(migrate, "staged")
    assert interrupted["phase"] == "copying" and interrupted["rows"] == copied
    # The final page sealed the native reservation. Reopening the source
    # after that boundary would turn a retry into a second migration.
    Path(migrate["source"]).rename(tmp_path / "source-offline")
    staged = run(migrate)
    assert staged["phase"] == "staged" and staged["rows"] == count
    assert run(migrate, "complete")["phase"] == "staged"
    published = run(migrate)
    assert (
        published["phase"] == "complete" and published["file_id"] == staged["file_id"]
    )
    assert run(migrate) == published
    plan = dict(
        rotation(),
        table="reports",
        max_rows=batch,
        expected_file_id=published["file_id"],
    )
    abandoned = dict(plan, operation_id=secrets.token_hex(16))
    assert run(abandoned)["rows"] == batch
    assert run(abandoned, "cancelled", cancel=True)["phase"] == "cancelling"
    cancelled = run(abandoned, cancel=True)
    assert cancelled["phase"] == "cancelled" and cancelled["cancelled_version"]
    assert run(abandoned) == cancelled
    # Recheck the original migration receipt after the staged successor
    # was removed, before allowing another rotation on the same table.
    assert run(migrate) == published
    assert run(plan, "copying")["phase"] == "planned"
    progress = run(plan)
    assert progress["phase"] == "copying" and progress["rows"] == batch
    while progress["rows"] < count - 1:
        previous = progress["rows"]
        progress = run(plan)
        assert progress["phase"] == "copying" and progress["rows"] == previous + batch
    assert run(plan, "complete")["phase"] == "staged"
    final = run(plan)
    assert final["phase"] == "complete" and final["rows"] == count
    assert final["file_id"] != published["file_id"]
    assert run(plan) == final

    with af.open(root, storage=af.Storage.DIRECTORY, **mount) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        history = db.protected_table("reports").policy()["retired_generations"]["files"]
        (prior,) = (record for record in history if record["version"] is None)
        digest = prior["keys"]["file_envelope_sha256"]
        if isinstance(digest, str):
            digest = digest.encode()
    recover = dict(
        operation="recover",
        table="reports",
        version=None,
        expected_file_id=final["file_id"],
        envelope_sha256=bytes(digest).hex(),
    )
    assert run(recover, "complete")["phase"] == "planned"
    assert run(recover)["phase"] == "complete"
    retire = dict(recover, operation="retire")
    assert run(retire)["phase"] == "verified"
    assert run(retire, "complete", reclaim=True)["phase"] == "reclaiming"
    assert run(retire, reclaim=True)["phase"] == "complete"
    assert run(retire)["phase"] == "complete"

    def check_successor(key_id, operation, receipt):
        # Cold-reopen with only the successor file and field keys. The root
        # directory has its own keyring and was never part of this rotation.
        for role in ("file", "field"):
            ring = Path(options[role + "_keyring"])
            successor = json.loads(ring.read_text())["keys"][1]
            assert successor["id"] == key_id
            ring.write_text(json.dumps(dict(active=key_id, keys=[successor])))
        assert run(operation) == receipt
        with af.open(root, storage=af.Storage.DIRECTORY, **mount) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            policy = table.policy()["policy"]
            for i in range(count):
                if i % 128 == 0:
                    read = _proof(
                        secret, policy, roles[:1], "read", relational=relational
                    )
                    decrypt = _proof(
                        secret,
                        policy,
                        [roles[0], roles[2]],
                        "read",
                        relational=relational,
                    )
                key = f"row-{i:05d}" if relational else str(i)
                assert table.get(read, key) == ({"visits": i}, None)
                if relational:
                    value = (
                        b"binary-private-legacy-\x00\xff"
                        + i.to_bytes(4, "little")
                        + b"x" * 1024
                    )
                    expected = ({"visits": i}, value)
                else:
                    expected = ({"visits": i, "notes": f"treatment-{i}"}, None)
                assert table.get(decrypt, key, decrypt=True) == expected

    check_successor("new", plan, final)

    for scope in ("field", "file"):
        ring = Path(options[scope + "_keyring"])
        keys = json.loads(ring.read_bytes())
        keys["keys"].append(dict(id="next", key=secrets.token_hex(32)))
        ring.write_text(json.dumps(keys))
        with af.open(root, storage=af.Storage.DIRECTORY, **mount) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            wrap = rewrap_plan(db.protected_table("reports"), secret, scope, "next")
            wrap["table"] = "reports"
        if scope == "file":
            assert run(wrap, "staged")["phase"] == "planned"
        receipt = run(wrap, "complete")
        assert receipt["phase"] == ("staged" if scope == "file" else "planned")
        confirmed = run(wrap)
        assert confirmed["phase"] == "complete"
        if scope == "file":
            assert confirmed["successor"] == receipt["successor"]
        assert run(wrap) == confirmed

    # The file rewrap retained the rotated version under the same file ID.
    # Verify and reclaim that exact predecessor before dropping its keys.
    assert wrap["scope"] == "file"
    assert wrap["version"] == wrap["expected_file_id"] == final["file_id"]
    predecessor = dict(
        retire,
        version=wrap["version"],
        envelope_sha256=wrap["file_envelope_sha256"],
    )
    assert run(predecessor)["phase"] == "verified"
    assert run(predecessor, reclaim=True)["phase"] == "complete"
    check_successor("next", wrap, confirmed)


def _run_managed_cli(args, *, stop, fleet=False):
    """Run one action in a fresh process using only on-disk operator inputs."""
    import subprocess
    import antfly_embedded as af

    program = "managed_fleet" if fleet else "managed_lifecycle"
    if stop:
        worker = "from test_managed_lifecycle import _crash_worker; _crash_worker()"
        entry = ["-c", worker, program, stop]
    else:
        entry = [program + ".py"]
    result = subprocess.run(
        [sys.executable, *entry, *args],
        cwd=Path(__file__).resolve().parent,
        env={
            **os.environ,
            "PYTHONPATH": str(Path(af.__file__).resolve().parents[1]),
        },
        timeout=90,
        capture_output=True,
        text=True,
    )
    assert result.returncode == (76 if stop else 0), result.stderr
    if not stop:
        return json.loads(result.stdout)


def _crash_worker():
    import managed_fleet
    import managed_lifecycle
    from recovery import lifecycle

    program, phase = sys.argv[1:3]
    fleet = program == "managed_fleet"
    save = lifecycle.LockedCheckpoint.save

    def publish(self, progress, **kwargs):
        # Skip Python cleanup, database close and lock release. No progress
        # from this process may be used to resume except durable files.
        if progress["phase"] == phase and (progress["operation"] == "fleet") == fleet:
            os._exit(76)
        return save(self, progress, **kwargs)

    lifecycle.LockedCheckpoint.save = publish
    cli = managed_fleet if fleet else managed_lifecycle
    cli.run(sys.argv[3:])


@pytest.mark.parametrize("kind", ["migrate", "rotate", "rewrap", "recover"])
def test_fleet_intent_requires_its_coordinator_before_open(
    tmp_path, monkeypatch, rewrap_table, kind
):
    from recovery import lifecycle, managed

    if kind == "migrate":
        run, state, _ = mock_migration_fleet(tmp_path)
    else:
        run, _, state = mock_fleet(tmp_path)
    secret = (tmp_path / "secret").read_bytes()
    if kind == "recover":
        plan = dict(
            operation=kind,
            table="docs",
            expected_file_id="ab" * 16,
            version=None,
            envelope_sha256="cd" * 32,
        )
        (tmp_path / "rotate").write_text(json.dumps(plan))
    if kind == "rewrap":
        plan = rewrap_plan(rewrap_table, secret, "file", "next")
        (tmp_path / "rotate").write_text(json.dumps(plan))
    plan = json.loads((tmp_path / "rotate").read_bytes())
    db = Mock()
    db.protected_table.return_value = rewrap_table
    af = Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    member = state / "members/0.json"
    save = lifecycle._save

    def interrupt(path, directory, progress, *args):
        saved = save(path, directory, progress, *args)
        if path == member:
            raise OSError("lost first intent")
        return saved

    with monkeypatch.context() as lost:
        lost.setattr(lifecycle, "_save", interrupt)
        with pytest.raises(OSError, match="lost first intent"):
            run()
    coordinator = (state / "fleet.json").read_bytes()
    original = member.read_bytes()
    preview = run("--dry-run")
    assert json.loads(original)["fleet_sha256"] == preview["plan_sha256"]
    assert preview["targets"][0]["progress"] == {"phase": "planned"}

    # The signed first intent may already cover committed native work. Neither
    # a direct continuation nor an independent cancellation may bypass peers.
    af.open.reset_mock()
    left = tmp_path / "left"
    store = managed.store_identity(left, None, migration=kind == "migrate")
    for cancel in (False, True) if lifecycle.can_cancel(plan) else (False,):
        with pytest.raises(ValueError, match="original fleet"):
            lifecycle.advance_offline(
                left,
                {},
                {},
                plan,
                member,
                operator_secret=secret,
                store=store,
                check_current=lambda: None,
                cancel=cancel,
                copy_file_id="12" * 16 if cancel and kind == "migrate" else None,
            )
        assert member.read_bytes() == original

    # A lost member reply is admissible only from this fleet, even with
    # the same plan, store identity and operator key.
    unsigned = json.loads(original)
    del unsigned["tag"]
    del unsigned["fleet_sha256"]
    for candidate in (unsigned, dict(unsigned, fleet_sha256="ff" * 32)):
        member.write_bytes(lifecycle._checkpoint_bytes(candidate, secret))
        for flags in ((), ("--dry-run",)):
            with pytest.raises(ValueError, match="original fleet"):
                run(*flags)
            assert (state / "fleet.json").read_bytes() == coordinator
    af.open.assert_not_called()
    member.write_bytes(original)
    assert run("--dry-run") == preview


def test_fleet_member_copy_cannot_resume_under_another_lock(tmp_path, monkeypatch):
    import shutil
    import managed_fleet

    run, _, state = mock_fleet(tmp_path)
    step = Mock(
        side_effect=lambda **kw: copy_receipt(tmp_path, "left", kw["checkpoint_pin"], 2)
    )
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    assert run()["pending_rows"] == 2
    preview = run("--dry-run")
    control = (state / "fleet.json").read_bytes()
    step.reset_mock()
    members = state / "members"
    original = tmp_path / "detached"
    members.rename(original)
    shutil.copytree(original, members)
    for flags in (("--dry-run",), ("--cancel",), ()):
        with pytest.raises(ValueError, match="checkpoint location changed"):
            run(*flags)
    step.assert_not_called()
    assert (state / "fleet.json").read_bytes() == control
    members.rename(tmp_path / "copy")
    original.rename(members)
    assert run("--dry-run") == preview


def test_fleet_checkpoint_copy_cannot_resume_under_another_lock(tmp_path, monkeypatch):
    import shutil
    import managed_fleet

    run, _, state = mock_fleet(tmp_path)
    step = Mock(side_effect=OSError("interrupted"))
    monkeypatch.setattr(managed_fleet.Member, "step", step)
    approved = run("--dry-run")["plan_sha256"]
    with pytest.raises(OSError, match="interrupted"):
        run("--expect-plan-sha256", approved)
    step.reset_mock()
    original = tmp_path / "original"
    state.rename(original)
    shutil.copytree(original, state)
    with pytest.raises(ValueError, match="differ from approved plan"):
        run("--expect-plan-sha256", approved)
    with pytest.raises(ValueError, match="lifecycle plan changed"):
        run()
    step.assert_not_called()
    state.rename(tmp_path / "copy")
    original.rename(state)
    assert run("--dry-run")["plan_sha256"] == approved


@pytest.mark.parametrize("change", ["cancel", "secret", "plan", "store", "coordinator"])
def test_fleet_member_admission_binds_approved_page(tmp_path, monkeypatch, change):
    import managed_fleet

    run, _, state = mock_fleet(tmp_path)
    af = Mock()
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    original = managed_fleet.Member.step

    def changed(member, **kwargs):
        if change == "cancel":
            kwargs["cancel"] = True
        elif change == "secret":
            monkeypatch.setattr(managed_fleet, "read_secret", lambda _: b"x" * 32)
        elif change == "plan":
            member.plan["max_rows"] += 1
        elif change == "store":
            member.store.identity["directory"] = "other"
        else:
            kwargs["checkpoint_pin"].fleet_sha256 = "ab" * 32
        return original(member, **kwargs)

    monkeypatch.setattr(managed_fleet.Member, "step", changed)
    with pytest.raises(ValueError, match="admission changed|store changed"):
        run()
    af.open.assert_not_called()
    assert not (state / "members/0.json").exists()
    assert json.loads((state / "fleet.json").read_bytes())["phase"] == "planned"


@pytest.fixture
def lifecycle_clock(monkeypatch):
    from recovery import evidence, lifecycle

    # Advance only lifecycle and verifier clocks, never pytest's process clock.
    clock = Mock()
    clock.monotonic.return_value = 100.0
    monkeypatch.setattr(lifecycle, "time", clock)
    monkeypatch.setattr(evidence, "time", clock)
    return clock.monotonic


@pytest.mark.parametrize("seconds", ["0", "-1", "nan", "inf"])
def test_fleet_invalid_timeout_never_admits_an_intent(tmp_path, seconds):
    call, _, state = mock_fleet(tmp_path)
    with pytest.raises(ValueError, match="invalid lifecycle timeout"):
        call("--timeout-seconds", seconds)
    assert not list(state.iterdir())


@pytest.fixture
def migration_limits():
    return {
        "max_rows": 4,
        "max_bytes": 1 << 20,
        "memory_bytes": 4 << 20,
        "concurrency": 1,
    }


@pytest.mark.parametrize(
    ("parent", "member"), [(110.0, 103.5), (103.5, 110.0), (103.5, None)]
)
def test_migration_native_calls_keep_earliest_deadline(
    tmp_path, lifecycle_clock, migration_limits, parent, member
):
    from recovery import operation_control

    db, plan = _sealed_migration(tmp_path)
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "checkpoint"

    def step():
        return advance(db, plan, checkpoint, operator_secret=secret, deadline=member)

    with operation_control.admitted(parent, migration_limits) as controller:
        lifecycle_clock.return_value = 100.125
        assert step()["phase"] == "staged"
        copy = db.migrate_plaintext_table.call_args.kwargs
        assert copy["timeout_ms"] == 3375
        assert copy["max_rows"] == migration_limits["max_rows"]
        assert copy["max_batch_bytes"] == migration_limits["memory_bytes"] // 4

        lifecycle_clock.return_value = 101.25
        db.list_tables.side_effect = [[], ["docs"]]
        assert step()["phase"] == "complete"
        publish = db.finish_plaintext_migration.call_args.kwargs
        assert publish["publish"] and publish["timeout_ms"] == 2250
        assert operation_control.current() is controller
        assert controller.deadline == parent


def test_migration_late_copy_resumes_sealed_stage_with_fresh_member_deadline(
    tmp_path, lifecycle_clock, migration_limits
):
    from recovery import operation_control

    db, plan = _sealed_migration(tmp_path)
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "checkpoint"
    copy = db.migrate_plaintext_table.side_effect

    def late_reply(*args, **kwargs):
        receipt = copy(*args, **kwargs)
        lifecycle_clock.return_value = 102.0
        return receipt

    db.migrate_plaintext_table.side_effect = late_reply
    with operation_control.admitted(110.0, migration_limits):
        with pytest.raises(VerificationError, match="deadline exceeded"):
            advance(db, plan, checkpoint, operator_secret=secret, deadline=102.0)
        assert json.loads(checkpoint.read_bytes())["phase"] == "planned"
        db.finish_plaintext_migration.assert_not_called()
        # A durable verified reservation survives a late native reply.
        # Reopen it within the retry allowance even if the export is gone.
        Path(plan["source"]).unlink()
        resumed = advance(db, plan, checkpoint, operator_secret=secret, deadline=103.5)
        assert resumed["phase"] == "staged"
        db.migrate_plaintext_table.assert_called_once()
        db.finish_plaintext_migration.assert_called_once()
        verify = db.finish_plaintext_migration.call_args.kwargs
        assert not verify["publish"] and verify["timeout_ms"] == 1500


def test_migration_deadline_covers_source_hash_before_intent(
    tmp_path, monkeypatch, lifecycle_clock
):
    from recovery import authority

    call, state, source = mock_migration_fleet(tmp_path)
    payload = b"x" * (512 * 1024)
    source.write_bytes(payload)
    plan = tmp_path / "rotate"
    plan.write_text(
        json.dumps(
            dict(
                json.loads(plan.read_text()),
                source_sha256=hashlib.sha256(payload).hexdigest(),
            )
        )
    )
    original = authority.hash_generation
    read = []

    def hash_input(stream, size, *, deadline):
        if size != len(payload):
            return original(stream, size, deadline=deadline)
        assert deadline == 101.0
        wrapped = Mock(wraps=stream)

        def expire(buffer):
            read.append(stream.readinto1(buffer))
            lifecycle_clock.return_value = deadline
            return read[-1]

        wrapped.readinto1.side_effect = expire
        return original(wrapped, size, deadline=deadline)

    with monkeypatch.context() as patch:
        patch.setattr(authority, "hash_generation", hash_input)
        with pytest.raises(VerificationError, match="deadline exceeded"):
            call("--timeout-seconds", "1")
    assert len(read) == 1 and 0 < read[0] < len(payload)
    assert not list(state.iterdir())
    assert call("--timeout-seconds", "1", "--dry-run")["phase"] == "planned"


@pytest.mark.parametrize("boundary", ["open", "after_page", "staging_sync"])
def test_managed_rotation_deadline_restarts_from_durable_intent(
    tmp_path, monkeypatch, lifecycle_clock, boundary
):
    import managed_lifecycle

    mock_fleet(tmp_path)
    directory = tmp_path / "left"
    (directory / "embedded/tables").mkdir()
    checkpoint = tmp_path / "checkpoint"
    db, af = Mock(), Mock()
    af.open.return_value = nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    table = db.protected_table.return_value
    pending_rotation(table, directory)
    args = [
        "--directory",
        str(directory),
        "--operator-secret-file",
        str(tmp_path / "secret"),
        "--options",
        str(tmp_path / "options"),
        "advance",
        "--plan",
        str(tmp_path / "rotate"),
        "--checkpoint",
        str(checkpoint),
    ]

    def page(**kwargs):
        if boundary == "after_page":
            lifecycle_clock.return_value = 101.0
        return dict(
            rows_copied=kwargs["after_rows"] + 2,
            complete=False,
            cancelled=False,
            file_id=rotation()["expected_file_id"],
        )

    def open_table(name):
        if boundary == "open":
            lifecycle_clock.return_value = 101.0
        return table

    sync = os.fsync

    def synced(fd):
        sync(fd)
        if boundary == "staging_sync" and table.rekey_field.called:
            lifecycle_clock.return_value = 101.0

    table.rekey_field.side_effect = page
    db.protected_table.side_effect = open_table
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", synced)
        with pytest.raises(VerificationError, match="deadline exceeded"):
            managed_lifecycle.run([*args, "--timeout-seconds", "1"])
    assert json.loads(checkpoint.read_bytes())["phase"] == "planned"
    assert not list(tmp_path.glob(".lifecycle-*"))
    assert table.rekey_field.call_count == int(boundary != "open")
    # A later budget changes neither the authenticated plan nor the successor.
    progress = managed_lifecycle.run(["--timeout-seconds", "2", *args])
    assert progress["phase"] == "copying" and progress["file_id"] == "ab" * 16
    assert progress["rows"] == 2
    assert all(
        call.kwargs["after_rows"] == 0 for call in table.rekey_field.call_args_list
    )


@pytest.mark.parametrize("expired_read", range(1, 7))
def test_rewrap_deadline_stops_between_inventory_reads(
    tmp_path, rewrap_table, lifecycle_clock, expired_read
):
    db = Mock()
    db.protected_table.return_value = rewrap_table
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "intent"
    plan = rewrap_plan(rewrap_table, secret, "file", "new")
    reads = []

    def observe(name):
        reads.append(name)
        if len(reads) == expired_read:
            lifecycle_clock.return_value = 101.0
        return getattr(rewrap_table, name).return_value

    for name in ("key_dependencies", "file_inventory", "policy"):
        getattr(rewrap_table, name).side_effect = lambda name=name, **kw: observe(name)
    with pytest.raises(VerificationError, match="deadline exceeded"):
        advance(db, plan, checkpoint, operator_secret=secret, deadline=101.0)
    assert len(reads) == expired_read
    assert not checkpoint.exists()
    rewrap_table.rewrap_key.assert_not_called()


@pytest.mark.parametrize("stop", ["deadline", "withdrawal"])
def test_inherited_limit_during_intent_sync_blocks_publication(
    tmp_path, rewrap_table, lifecycle_clock, monkeypatch, stop
):
    from recovery import operation_control

    db = Mock()
    db.protected_table.return_value = rewrap_table
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "intent"
    plan = rewrap_plan(rewrap_table, secret, "file", "new")
    sync = os.fsync
    withdrawn = False

    def interrupted(fd):
        nonlocal withdrawn
        sync(fd)
        if stat.S_ISREG(os.fstat(fd).st_mode):
            if stop == "withdrawal":
                withdrawn = True
            else:
                lifecycle_clock.return_value = 101.0

    monkeypatch.setattr(os, "fsync", interrupted)
    error = InterruptedError if stop == "withdrawal" else VerificationError
    with (
        pytest.raises(error, match="withdrawn|deadline exceeded"),
        operation_control.admitted(
            101.0,
            dict(max_rows=8, max_bytes=1 << 20, memory_bytes=4 << 20, concurrency=1),
            cancelled=lambda: withdrawn,
        ),
    ):
        advance(db, plan, checkpoint, operator_secret=secret)
    assert not checkpoint.exists()
    assert not list(tmp_path.glob(".lifecycle-*"))
    rewrap_table.rewrap_key.assert_not_called()


def test_retirement_expiry_preserves_verified_cut(tmp_path, lifecycle_clock):
    plan, path, secret, store, _, receipt = verified_retirement_checkpoint(tmp_path)
    db = Mock()
    table = db.protected_table.return_value

    def late(**kwargs):
        lifecycle_clock.return_value = 101.0
        return {"file_id": plan["expected_file_id"]}

    table.key_dependencies.side_effect = late
    with pytest.raises(VerificationError, match="deadline exceeded"):
        advance(
            db,
            plan,
            path,
            operator_secret=secret,
            store=store,
            reclaim=True,
            deadline=101.0,
        )
    assert path.read_bytes() == receipt
    table.file_inventory.assert_not_called()
    table.verify_retired_file.assert_not_called()
    table.reclaim_retired_file.assert_not_called()


def test_rewrap_deadline_after_publication_settles_without_repeating(
    tmp_path, rewrap_table, lifecycle_clock
):
    db = Mock()
    db.protected_table.return_value = rewrap_table
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "intent"
    plan = rewrap_plan(rewrap_table, secret, "file", "new")

    def publish(*args, **kwargs):
        if kwargs["stage_only"]:
            return stage_rewrap(rewrap_table, kwargs)
        publish_rewrap(rewrap_table, kwargs)
        lifecycle_clock.return_value = 101.0
        return True

    rewrap_table.rewrap_key.side_effect = publish
    with pytest.raises(VerificationError, match="deadline exceeded"):
        advance(db, plan, checkpoint, operator_secret=secret, deadline=101.0)
    assert json.loads(checkpoint.read_bytes())["phase"] == "staged"
    result = advance(db, plan, checkpoint, operator_secret=secret, deadline=102.0)
    assert result["phase"] == "complete"
    assert rewrap_table.rewrap_key.call_count == 2


@pytest.mark.parametrize("kind", ["retire", "recover"])
def test_fleet_deadline_is_shared_across_cold_verification(
    tmp_path, monkeypatch, lifecycle_clock, kind
):
    call, _, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch, kind
    )
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    last = (state / "fleet.json").read_bytes()

    def left_read(*args, **kwargs):
        lifecycle_clock.return_value = 100.75

    def right_read(*args, **kwargs):
        lifecycle_clock.return_value = 101.0

    left.verify_retired_file.side_effect = left_read
    right.verify_retired_file.side_effect = right_read
    with pytest.raises(VerificationError, match="deadline exceeded"):
        call("--timeout-seconds", "1")
    assert (state / "fleet.json").read_bytes() == last
    assert not removals and all(path.is_file() for path in files)
    left.verify_retired_file.side_effect = None
    right.verify_retired_file.side_effect = None
    expected = "verified" if kind == "retire" else "complete"
    assert call("--timeout-seconds", "1")["phase"] == expected


@pytest.mark.parametrize("boundary", ["intent", "removed"])
def test_fleet_retirement_deadline_keeps_reclaim_intent(
    tmp_path, monkeypatch, lifecycle_clock, boundary
):
    from recovery import lifecycle

    call, _, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch
    )
    assert call()["cursor"] == 1
    assert call()["phase"] == "verifying"
    assert call()["phase"] == "verified"
    save = lifecycle._save
    remove = left.reclaim_retired_file.side_effect

    def saved(path, directory, progress, *args):
        value = save(path, directory, progress, *args)
        if (
            boundary == "intent"
            and progress["operation"] == "retire"
            and progress["phase"] == "reclaiming"
        ):
            lifecycle_clock.return_value = 101.0
        return value

    def removed(*args, **kwargs):
        value = remove(*args, **kwargs)
        if boundary == "removed":
            lifecycle_clock.return_value = 101.0
        return value

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", saved)
        patch.setattr(left.reclaim_retired_file, "side_effect", removed)
        with pytest.raises(VerificationError, match="deadline exceeded"):
            call("--timeout-seconds", "1", "--reclaim")
    for path in (state / "fleet.json", state / "members/0.json"):
        assert json.loads(path.read_bytes())["phase"] == "reclaiming"
    assert removals == files[: int(boundary == "removed")]
    with pytest.raises(ValueError, match="before any reclaim intent"):
        call("--cancel")
    assert call("--timeout-seconds", "1", "--reclaim")["cursor"] == 1
    assert removals == files[:1]
    right.reclaim_retired_file.assert_not_called()


def test_migration_deadline_keeps_exact_cancellation_after_cleanup(
    interrupted_migration, lifecycle_clock
):
    step, path, job, db = interrupted_migration
    action = dict(cancel=True, copy_file_id=job["file_id"])

    def cleanup(*args, **kwargs):
        db.pending_plaintext_migrations.return_value = []
        lifecycle_clock.return_value = 101.0

    db.cancel_plaintext_copy.side_effect = cleanup
    with pytest.raises(VerificationError, match="deadline exceeded"):
        step(**action, deadline=101.0)
    intent = json.loads(path.read_bytes())
    assert intent["phase"] == "cancelling" and intent["stage_id"] == job["stage_id"]
    with pytest.raises(ValueError, match="explicit cancellation"):
        step()
    assert step(**action, deadline=102.0)["phase"] == "cancelled"
    db.cancel_plaintext_copy.assert_called_once()
    db.migrate_plaintext_table.assert_called_once()


@pytest.mark.parametrize("approval", [False, None, 1, "expired"])
def test_fleet_reclaim_requires_fresh_positive_approval_before_unlink(
    tmp_path, monkeypatch, lifecycle_clock, approval
):
    from functools import partial

    offline, _, _, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch
    )
    gate = Mock()
    fleet = partial(offline, before_reclaim=gate)
    assert fleet()["cursor"] == 1
    assert fleet()["phase"] == "verifying"
    assert fleet()["phase"] == "verified"
    gate.assert_not_called()

    def approve():
        if gate.call_count == 1:
            return True
        if approval == "expired":
            lifecycle_clock.return_value = 101.0
            return True
        return approval

    gate.side_effect = approve
    failure = (
        pytest.raises(VerificationError, match="deadline exceeded")
        if approval == "expired"
        else pytest.raises(ValueError, match="approval denied")
    )
    with failure:
        fleet("--timeout-seconds", "1", "--reclaim")
    assert gate.call_count == 2
    assert not removals and all(path.is_file() for path in files)
    left.reclaim_retired_file.assert_not_called()
    right.reclaim_retired_file.assert_not_called()
    gate.side_effect = None
    gate.return_value = True
    assert fleet("--timeout-seconds", "1", "--reclaim")["cursor"] == 1
    assert gate.call_count == 4
    assert removals == files[:1]


@pytest.mark.parametrize(
    "event", ["signal", "lost_fleet", "cancel", "oversized", "missing"]
)
def test_fleet_resumes_exact_private_migration_window_without_plaintext(
    tmp_path, monkeypatch, event
):
    import signal
    from recovery import lifecycle

    call, state, source = mock_migration_fleet(tmp_path)
    db, af = Mock(), Mock()
    af.open.side_effect = lambda *args, **kw: nullcontext(db)
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    file_id, stage_id = "bc" * 16, "ab" * 16
    stage = tmp_path / "left/embedded/tables" / (".antfly-protected-" + stage_id)
    candidate = stage / "table.aflite"
    jobs = []
    windows = []
    previous = signal.getsignal(signal.SIGTERM)
    db.list_tables.return_value = []
    db.pending_plaintext_migrations.side_effect = lambda **kw: deepcopy(jobs)

    def page(name, schema, **request):
        after = request["after_rows"]
        assert request["stage_only"]
        assert request["max_rows"] == 2
        assert request["max_batch_bytes"] == 1 << 20
        assert 0 < request["timeout_ms"] <= 60_000
        windows.append(after)
        if after == 0:
            assert not jobs
            stage.mkdir(parents=True, mode=0o700)
            candidate.write_bytes(b"page")
            jobs.append(
                dict(
                    operation_id=request["operation_id"],
                    table=name,
                    table_id=4,
                    stage_id=stage_id,
                    file_id=file_id,
                    source_sha256=request["source_sha256"],
                    state="copying",
                    rows=0,
                    file_sha256=None,
                )
            )
        else:
            assert after == 2 and jobs[0]["operation_id"] == request["operation_id"]
            candidate.write_bytes(b"sealed")
            jobs[0].update(
                state="verified",
                rows=3,
                file_sha256=hashlib.sha256(b"sealed").hexdigest(),
            )
            if event == "signal":
                assert signal.getsignal(signal.SIGTERM) != previous
                signal.raise_signal(signal.SIGTERM)
        return dict(
            file_id=file_id,
            rows=2 if after == 0 else 3,
            verified=after != 0,
            source_sha256=request["source_sha256"],
        )

    def finish(*args, reservation, publish, **kw):
        assert not publish and reservation == jobs[0]
        assert not source.exists()
        return dict(reservation)

    def cancel(*args, **kw):
        assert kw["file_id"] == jobs[0]["file_id"]
        jobs.clear()
        candidate.unlink()
        stage.rmdir()

    db.migrate_plaintext_table.side_effect = page
    db.finish_plaintext_migration.side_effect = finish
    db.cancel_plaintext_copy.side_effect = cancel
    flags = [
        "--timeout-seconds",
        "60",
        "--memory-bytes",
        str(4 << 20),
        "--max-rows",
        "2",
    ]
    first = call(*flags)
    assert first["pending_copying"] and first["pending_rows"] == 2
    assert first["pending_file_id"] == file_id and first["pending_stage_id"] == stage_id
    if event == "missing":
        candidate.unlink()
        with pytest.raises(
            ValueError, match="acknowledged migration stage disappeared"
        ):
            call(*flags)
        assert windows == [0]
        return
    if event == "oversized":
        previous_receipt = (state / "fleet.json").read_bytes()
        candidate.write_bytes(b"x" * 15)
        flags.extend(("--max-bytes", "14"))
        with pytest.raises(ValueError, match="staged migration exceeds byte limit"):
            call(*flags)
        assert (state / "fleet.json").read_bytes() == previous_receipt
        assert windows == [0]
    if event in ("cancel", "oversized"):
        source.rename(tmp_path / "unmounted")
        assert (
            call(*flags, "--cancel", "--copy-file-id", file_id)["phase"] == "cancelled"
        )
        db.cancel_plaintext_copy.assert_called_once()
        assert not jobs and not stage.exists() and windows == [0]
        return
    original = (state / "fleet.json").read_bytes()
    save = lifecycle.LockedCheckpoint.save

    def interrupt(self, progress, **options):
        if event == "lost_fleet" and progress["operation"] == "fleet":
            raise OSError("lost coordinator receipt")
        return save(self, progress, **options)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle.LockedCheckpoint, "save", interrupt)
        with pytest.raises(
            OSError, match="operation interrupted|lost coordinator receipt"
        ):
            call(*flags)
    assert signal.getsignal(signal.SIGTERM) == previous
    assert (state / "fleet.json").read_bytes() == original
    source.rename(tmp_path / "unmounted")
    resumed = call(*flags)
    assert resumed["step"]["phase"] == "staged"
    assert resumed["pending_rows"] == 3 and resumed["pending_file_id"] == file_id
    assert resumed["pending_file_sha256"] == jobs[0]["file_sha256"]
    assert windows == [0, 2]
    assert db.finish_plaintext_migration.call_count == int(event == "signal")


@pytest.mark.parametrize("kind", ["recover", "retire"])
def test_member_and_fleet_budget_guard_history_before_open(tmp_path, monkeypatch, kind):
    call, _, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch, kind
    )
    # One cold verification pins six active bytes and eight retained bytes.
    with pytest.raises(ValueError, match="exceeds byte limit"):
        call("--max-bytes", "13")
    left.verify_retired_file.assert_not_called()
    assert call("--max-bytes", "14")["cursor"] == 1
    previous = (state / "fleet.json").read_bytes()
    with pytest.raises(ValueError, match="exceeds byte limit"):
        call("--max-bytes", "27")
    right.verify_retired_file.assert_not_called()
    assert (state / "fleet.json").read_bytes() == previous
    assert call("--max-bytes", "28")["phase"] == "verifying"
    assert call("--max-bytes", "28")["phase"] == (
        "verified" if kind == "retire" else "complete"
    )
    assert not removals and all(path.exists() for path in files)


@pytest.mark.parametrize("retained", ["rotate", "options"])
def test_fleet_bounds_all_retained_control_documents_before_intent(tmp_path, retained):
    call, state, _ = mock_migration_fleet(tmp_path)
    path = tmp_path / retained
    document = json.loads(path.read_bytes())
    target = document["schema"] if retained == "rotate" else document
    target["description"] = "a" * (128 << 10)
    path.write_text(json.dumps(document))
    # The same file fits each individual read. The two decoded documents,
    # receipt slots and roster do not fit the smaller invocation together.
    with pytest.raises(ValueError, match="fleet metadata exceeds memory budget"):
        call("--memory-bytes", str(4 << 20), "--dry-run")
    assert call("--memory-bytes", str(8 << 20), "--dry-run")["count"] == 2
    assert not list(state.iterdir())


def test_fleet_limits_checked_before_first_receipt(tmp_path):
    call, state, source = mock_migration_fleet(tmp_path)
    with pytest.raises(ValueError, match="migration source exceeds byte limit"):
        call("--max-bytes", "6")
    with pytest.raises(ValueError, match="fleet migration sources exceed byte limit"):
        call("--max-bytes", "13")
    assert not list(state.iterdir())
    assert source.read_bytes() == b"fixture"
    (tmp_path / "rotate").write_text(json.dumps(rotation()))
    with pytest.raises(ValueError, match="rotation exceeds row limit"):
        call("--max-rows", "1")
    assert not list(state.iterdir())
