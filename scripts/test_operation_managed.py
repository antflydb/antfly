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

"""Real encrypted directory operations, including lost durable replies."""

import json
import os
import secrets
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation as cli
from recovery import lifecycle, managed, operations
from recovery.evidence import RecoveryDeadlineExceeded, canonical_json_sha256 as digest
from recovery.operation_managed import Migration, Rewrap, Rotate
from test_managed_lifecycle import (
    cancel_installed_rewrap,
    managed_operation_fixture,
    publish_rewrap,
    rewrap_plan,
    rotation,
    rotation_job,
)
from test_managed_lifecycle import rewrap_table as rewrap_fixture
from test_operations import after_receipt_sync

rewrap_table = rewrap_fixture


class LostReply(BaseException):
    pass


@pytest.fixture(params=[False, True], ids=["document", "released-column"])
def store(tmp_path, monkeypatch, request):
    if not os.getenv("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged libantfly")
    case = managed_operation_fixture(tmp_path, monkeypatch, request.param)
    state = tmp_path / "operations"
    state.mkdir(mode=0o700)
    key = tmp_path / "controller"
    key.touch(mode=0o600)
    key.write_bytes(os.urandom(32))

    def make(member, **extra):
        plan = dict(
            version=1,
            operation=member["operation"],
            operation_id=member.get("operation_id", secrets.token_hex(16)),
            backend="local",
            spec=dict(
                directory=str(case.root),
                options=str(case.config),
                operator_secret=str(case.operator),
                plan=member,
                **case.mount,
                **extra,
            ),
            limits=dict(
                max_rows=case.batch,
                memory_bytes=64 << 20,
                max_bytes=1 << 30,
                concurrency=1,
            ),
        )
        source = tmp_path / (plan["operation_id"] + ".plan")
        source.write_text(json.dumps(plan))

        def turn(action="advance", *args):
            return cli.run(
                [
                    action,
                    "--state-dir",
                    str(state),
                    "--plan",
                    str(source),
                    "--controller-secret-file",
                    str(key),
                    *args,
                ]
            )

        return turn

    def lose(turn, phase, *args):
        with monkeypatch.context() as m:
            original = operations.Cursor.save

            def save(cursor, **fields):
                if fields.get("phase") == phase:
                    raise LostReply()
                return original(cursor, **fields)

            m.setattr(operations.Cursor, "save", save)
            with pytest.raises(LostReply):
                turn("advance", *args)
        assert turn("status")["claimed"]

    case.relational = request.param
    case.start = make
    case.lose = lose
    return case


def advance_to(turn, target):
    for _ in range(32):
        state = turn()
        if state["phase"] == target:
            return state
    pytest.fail("operation made no progress")


@pytest.fixture
def staged_copy(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    root = tmp_path / "store"
    tables = root / "embedded/tables"
    tables.mkdir(parents=True)
    key = tmp_path / "operator"
    key.touch(mode=0o600)
    key.write_bytes(os.urandom(32))
    source = tmp_path / "source"
    source.write_bytes(b"row")
    (tmp_path / "keys").write_text("{}")
    config = tmp_path / "options"
    config.write_text(json.dumps(dict(file_keyring="keys", field_keyring="keys")))
    operation_id = secrets.token_hex(16)
    spec = dict(
        directory=str(root),
        directory_owner="test",
        directory_keyring=str(tmp_path / "keys"),
        operator_secret=str(key),
        options=str(config),
        plan=dict(
            operation="migrate",
            table="orders",
            schema=dict(mode="protected_document"),
            source=str(source),
            source_sha256=secrets.token_hex(32),
        ),
    )
    plan = dict(
        operation_id=operation_id,
        spec=spec,
        operation="migrate",
        backend="local",
        version=1,
        limits=dict(max_rows=1, max_bytes=8, memory_bytes=4 << 20, concurrency=1),
    )
    controller = os.urandom(32)
    jobs, calls = [], []
    h = SimpleNamespace(
        source=source, jobs=jobs, calls=calls, limits=[], payload=b"sealed", plan=plan
    )

    def copy(name, schema, **request):
        calls.append(request.get("max_rows"))
        h.limits.append(
            {k: request[k] for k in ("timeout_ms", "max_batch_bytes") if k in request}
        )
        if not jobs:
            assert request["max_rows"] == 1 and request["after_rows"] == 0
            stage_id = secrets.token_hex(16)
            stage = tables / (".antfly-protected-" + stage_id)
            stage.mkdir()
            (stage / "table.aflite").write_bytes(h.payload)
            jobs.append(
                dict(
                    table=name,
                    operation_id=request["operation_id"],
                    file_id=secrets.token_hex(16),
                    stage_id=stage_id,
                    table_id=2,
                    source_sha256=request["source_sha256"],
                    rows=1,
                    state="verified",
                    file_sha256=secrets.token_hex(32),
                )
            )
        return dict(jobs[0], verified=True)

    def finish(name, schema, *, reservation, operator_secret, publish, timeout_ms):
        assert not publish and reservation == jobs[0]
        assert reservation["state"] == "verified" and reservation["table"] == name
        calls.append(None)
        h.limits.append(dict(timeout_ms=timeout_ms))
        return dict(reservation)

    @contextmanager
    def opened(*args, **kwargs):
        yield SimpleNamespace(
            finish_plaintext_migration=finish,
            pending_plaintext_migrations=lambda **kw: jobs,
            migrate_plaintext_table=copy,
            protected_table=lambda name: None,
            list_tables=lambda: [],
        )

    monkeypatch.setattr(lifecycle, "open_offline", opened)

    def turn(action="advance", *, deadline=None):
        checkpoint = tmp_path / (plan["operation_id"] + ".json")
        return operations.run(
            plan,
            checkpoint,
            operator_secret=controller,
            action=action,
            deadline=deadline,
            adapter=Migration(spec, checkpoint),
        )

    h.turn = turn
    return h


@pytest.mark.parametrize(
    "remaining,expected_ms", [(1 / 1024, 1), (1.125, 1125), (2**32, 2**32 - 1)]
)
def test_migration_uses_remaining_deadline_and_ephemeral_copy_budget(
    staged_copy, monkeypatch, remaining, expected_ms
):
    h = staged_copy
    advance_to(h.turn, "execute")
    clock = [100.0]
    reservations = lifecycle.migration_reservations

    def observe(db, secret):
        pending = reservations(db, secret)
        if not pending:
            clock[0] += 2
        return pending

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(lifecycle, "migration_reservations", observe)
    assert h.turn(deadline=clock[0] + 2 + remaining)["phase"] == "verify"
    assert h.limits == [dict(timeout_ms=expected_ms, max_batch_bytes=1 << 20)]
    # A cold recheck can only consume this reservation, without the source.
    h.source.unlink()
    assert h.turn(deadline=clock[0] + 3)["phase"] == "publish"
    assert h.limits[-1] == {"timeout_ms": 3000}
    slot = h.source.parent / (h.plan["operation_id"] + ".json")
    for field in ("timeout_ms", "max_batch_bytes", "copy_limits"):
        assert field not in slot.read_text() and field not in json.dumps(h.plan)


@pytest.mark.parametrize("expired_read", ["tables", "reservations"])
def test_migration_validation_stops_between_catalog_reads_and_source_pin(
    staged_copy, monkeypatch, expired_read
):
    from recovery import operation_managed

    h = staged_copy
    clock = [100.0]
    reads = []
    original = operation_managed._migration_input

    def observe(which):
        reads.append(which)
        if which == expired_read:
            clock[0] = 101.0
        return []

    @contextmanager
    def opened(*args, **kwargs):
        yield SimpleNamespace(
            list_tables=lambda: observe("tables"),
            pending_plaintext_migrations=lambda **kwargs: observe("reservations"),
        )

    def source(*args):
        reads.append("source")
        return original(*args)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "open_offline", opened)
        patch.setattr(operation_managed, "_migration_input", source)
        with pytest.raises(operations.OperationFailed, match="deadline"):
            h.turn(deadline=101.0)
    expected = ["tables"] if expired_read == "tables" else ["tables", "reservations"]
    assert reads == expected
    assert h.turn("status")["phase"] == "validate" and not h.calls
    assert h.turn(deadline=102.0)["phase"] == "prepare"


@pytest.mark.parametrize("expired_pin", [1, 2])
def test_migration_verification_stops_after_a_slow_stage_pin(
    staged_copy, monkeypatch, expired_pin
):
    h = staged_copy
    advance_to(h.turn, "verify")
    clock = [100.0]
    observations = []
    original_open = lifecycle.open_offline
    original_pin = managed.StorePin.pin_stage

    @contextmanager
    def opened(*args, **kwargs):
        with original_open(*args, **kwargs) as db:
            db.list_tables = lambda: observations.append("list") or []
            yield db

    def pin(*args, **kwargs):
        original_pin(*args, **kwargs)
        observations.append("pin")
        if observations.count("pin") == expired_pin:
            clock[0] = 101.0

    with monkeypatch.context() as patch:
        patch.setattr(time, "monotonic", lambda: clock[0])
        patch.setattr(lifecycle, "open_offline", opened)
        patch.setattr(managed.StorePin, "pin_stage", pin)
        with pytest.raises(operations.OperationFailed, match="deadline"):
            h.turn(deadline=101.0)
    assert observations == (["pin"] if expired_pin == 1 else ["pin", "list", "pin"])
    assert h.calls == [1, None][:expired_pin]
    assert h.turn("status")["phase"] == "verify"
    assert h.turn()["phase"] == "publish"
    assert h.calls.count(1) == 1


def test_migration_retries_expired_admission_with_fresh_window(
    staged_copy, monkeypatch
):
    h = staged_copy
    advance_to(h.turn, "execute")
    clock = [100.0]
    reservations = lifecycle.migration_reservations

    def observe(db, secret):
        clock[0] += 2
        return reservations(db, secret)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "migration_reservations", observe)
        with pytest.raises(operations.OperationFailed, match="deadline"):
            h.turn(deadline=clock[0] + 1)
    assert not h.calls
    assert h.turn(deadline=clock[0] + 5)["phase"] == "verify"
    assert h.limits == [dict(timeout_ms=5000, max_batch_bytes=1 << 20)]


def test_managed_rotation_checks_batch_size_before_open(staged_copy):
    h = staged_copy
    inner = rotation()
    spec = dict(h.plan["spec"], plan=inner)
    plan = dict(
        h.plan, operation="rotate", operation_id=inner["operation_id"], spec=spec
    )
    adapter = Rotate(spec, h.source.with_suffix(".json"))
    with pytest.raises(ValueError, match="rotation exceeds row limit"):
        operations.describe(plan, adapter)
    plan["limits"]["max_rows"] = inner["max_rows"]
    assert (
        operations.describe(plan, adapter)["estimated"]["rows_per_turn"]
        == inner["max_rows"]
    )
    assert not h.calls


def test_rotation_cancel_resumes_deferred_cleanup_under_a_fresh_deadline(
    staged_copy, monkeypatch
):
    h = staged_copy
    inner = rotation()
    spec = dict(h.plan["spec"], plan=inner)
    plan = dict(
        h.plan,
        operation="rotate",
        operation_id=inner["operation_id"],
        spec=spec,
        limits=dict(h.plan["limits"], max_rows=inner["max_rows"]),
    )
    checkpoint = h.source.parent / (plan["operation_id"] + ".json")
    controller = os.urandom(32)
    clock = [100.0]
    windows = []
    tables = Path(spec["directory"]) / "embedded/tables"
    version = "ab" * 16
    candidate = tables / managed._filename(4, version)
    (tables / managed._filename(4, None)).write_bytes(b"source")
    files = [dict(role="active", version=None, presence="file")]
    policy = dict(policy=dict(table_id=4))
    source = inner["expected_file_id"]

    def inventory(**kwargs):
        if candidate.exists():
            clock[0] += 1  # Inspecting the staged generation spends turn time.
        return dict(table_id=4, file_generations=deepcopy(files))

    def rekey(**kw):
        assert kw["operation_id"] == inner["operation_id"]
        if not kw.get("cancel"):
            assert kw["stage_only"] and not candidate.exists()
            candidate.write_bytes(b"private")
            policy["field_rekey"] = rotation_job(inner, version)
            files.append(dict(role="pending", version=version, presence="file"))
            return dict(file_id=source, complete=False, cancelled=False, rows_copied=1)
        assert "max_batch_bytes" not in kw
        windows.append(kw["timeout_ms"])
        if len(windows) == 1:
            job = policy.pop("field_rekey")
            record = dict(
                version=job["successor"]["file_id"],
                keys=dict(
                    file_id=job["successor"]["file_id"],
                    file_wrapping_key_id=job["file_key_id"],
                    field_wrapping_key_id=job["field_key_id"],
                ),
                cancelled_rekey=dict(
                    operation_id=job["operation_id"],
                    source_file_id=job["source_file_id"],
                ),
            )
            policy["retired_generations"] = dict(files=[record])
            files[1]["role"] = "cancelled"
            clock[0] += kw["timeout_ms"] / 1000
            cleanup = "deferred"
        else:
            assert files[1]["role"] == "cancelled"
            candidate.unlink()
            files[1]["presence"] = "missing"
            cleanup = "removed"
        return dict(
            file_id=source,
            cancelled=True,
            complete=False,
            rows_copied=0,
            cleanup=cleanup,
        )

    @contextmanager
    def opened(*args, **kwargs):
        table = SimpleNamespace(
            key_dependencies=lambda **kw: dict(file_id=source),
            policy=lambda: deepcopy(policy),
            file_inventory=inventory,
            rekey_field=rekey,
        )
        yield SimpleNamespace(protected_table=lambda name: table)

    def turn(action="advance", *, seconds=5, expected=None):
        return operations.run(
            plan,
            checkpoint,
            operator_secret=controller,
            adapter=Rotate(spec, checkpoint),
            action=action,
            deadline=clock[0] + seconds,
            expected=expected,
        )

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(lifecycle, "open_offline", opened)
    advance_to(turn, "execute")
    assert turn()["progress"]["rows"] == 1
    with pytest.raises(operations.OperationFailed, match="deadline"):
        turn("cancel", seconds=1)
    assert not windows and files[1]["role"] == "pending"
    with pytest.raises(operations.OperationFailed, match="deadline") as failed:
        turn("cancel", seconds=2.125)
    receipt = failed.value.report
    assert receipt["phase"] == "cancel" and receipt["claimed"]
    assert not receipt["evidence"] and candidate.exists()
    done = turn("cancel", seconds=3, expected=receipt["checkpoint_sha256"])
    assert done["evidence"]["cancel"]["cancelled_version"] == version
    assert done["phase"] == "cancelled" and not candidate.exists()
    assert turn("cancel") == done and windows == [1125, 2000]
    assert "timeout_ms" not in checkpoint.read_text()


@pytest.mark.parametrize("phase", ["execute", "publish", "cancel"])
def test_rotation_preflight_stops_after_a_slow_generation_check(
    staged_copy, rewrap_table, monkeypatch, phase
):
    plan = rotation()
    spec = dict(staged_copy.plan["spec"], plan=plan)
    adapter = Rotate(spec, staged_copy.source.with_suffix(".json"))
    version = "cc" * 16
    candidate = (
        Path(spec["directory"]) / "embedded/tables" / managed._filename(2, version)
    )
    candidate.write_bytes(b"sealed")
    table = rewrap_table
    active = dict(file_id=plan["expected_file_id"])
    table.key_dependencies.return_value = active
    table.policy.return_value["field_rekey"] = rotation_job(plan, version)
    progress = dict(source=digest(active))
    clock = [100.0]
    if phase != "execute":
        progress.update(file_id=version, rows=1, phase="staged")

    @contextmanager
    def opened(*args, **kwargs):
        yield SimpleNamespace(protected_table=lambda name: table)

    if phase == "cancel":

        def inventory(**kwargs):
            clock[0] = 101.0
            return dict(
                file_generations=[
                    dict(version=version, role="pending", presence="file")
                ]
            )

        table.file_inventory.side_effect = inventory
    else:
        method = "pin_rotation_reservation" if phase == "execute" else "pin_active"
        original = getattr(managed.StorePin, method)

        def pin(*args):
            original(*args)
            clock[0] = 101.0

        monkeypatch.setattr(managed.StorePin, method, pin)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(lifecycle, "open_offline", opened)
    ctx = operations.Context(
        plan["operation_id"], phase, 101.0, 2, 64 << 20, 1 << 20, lambda: None, {}, True
    )
    with pytest.raises(RecoveryDeadlineExceeded):
        getattr(adapter, phase)(ctx, progress)
    if phase == "cancel":
        table.policy.assert_not_called()
    else:
        table.key_dependencies.assert_not_called()
    table.rekey_field.assert_not_called()
    assert candidate.read_bytes() == b"sealed"


@pytest.mark.parametrize("late_receipt", [False, True])
def test_rotation_copy_verification_and_publication_share_one_deadline(
    staged_copy, monkeypatch, late_receipt
):
    h = staged_copy
    spec = dict(h.plan["spec"], plan=rotation())
    plan = spec["plan"]
    adapter = Rotate(spec, h.source.with_suffix(".json"))
    next_file = "cc" * 16
    tables = Path(spec["directory"]) / "embedded/tables"
    (tables / managed._filename(2, next_file)).write_bytes(b"sealed")
    active = dict(file_id=plan["expected_file_id"])
    clock = [100.0]
    windows = []

    def dependencies(**kwargs):
        clock[0] += 1
        return active

    def copy(**kw):
        windows.append(
            (
                kw["timeout_ms"],
                kw["max_batch_bytes"],
                kw["stage_only"],
                kw["after_rows"],
            )
        )
        assert kw["operation_id"] == plan["operation_id"]
        if kw["verified_successor"]:
            assert kw["verified_successor"] == dict(file_id=next_file, rows_copied=1)
        if kw["stage_only"]:
            return dict(
                file_id=active["file_id"],
                staged_file_id=next_file,
                complete=False,
                cancelled=False,
                rows_copied=1,
            )
        return dict(file_id=next_file, complete=True, cancelled=False, rows_copied=1)

    def policy():
        if late_receipt:
            clock[0] = ctx.deadline
        return dict(policy=dict(table_id=2), field_rekey=rotation_job(plan, next_file))

    @contextmanager
    def opened(*args, **kwargs):
        table = SimpleNamespace(
            key_dependencies=dependencies, rekey_field=copy, policy=policy
        )
        yield SimpleNamespace(protected_table=lambda name: table)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(lifecycle, "open_offline", opened)
    monkeypatch.setattr(
        lifecycle,
        "_complete_rotation",
        lambda *a: dict(file_id=next_file, active_dependencies_sha256="ab" * 32),
    )
    ctx = operations.Context(
        plan["operation_id"],
        "execute",
        clock[0] + 4 + 1 / 1024,
        2,
        64 << 20,
        1 << 20,
        lambda: None,
        {},
        False,
        save_dispatch=lambda member, rows: None,
    )
    if late_receipt:
        monkeypatch.setattr(
            managed.StorePin,
            "pin_cold_active",
            lambda *args: pytest.fail("opened a candidate after the deadline"),
        )
        with pytest.raises(RecoveryDeadlineExceeded):
            adapter.execute(ctx, dict(source=digest(active)))
        assert windows == [(3001, 2 << 20, True, 0)]
        return
    stage = adapter.execute(ctx, dict(source=digest(active)))
    verified = adapter.verify(replace(ctx, phase="verify"), stage.data)
    receipt = adapter.publish(
        replace(ctx, phase="publish", evidence={"verify": verified.evidence}),
        verified.data,
    )
    assert receipt.evidence["file_id"] == next_file
    assert windows == [
        (3001, 2 << 20, True, 0),
        (2001, 2 << 20, True, None),
        (1001, 2 << 20, False, None),
    ]
    for step in (stage, verified, receipt):
        assert "timeout_ms" not in json.dumps([step.data, step.evidence])
        assert "max_batch_bytes" not in json.dumps([step.data, step.evidence])


class RewrapStore:
    """Model SDK catalog replies and exercise real file pins on disk."""

    receipt = dict(version="ee" * 16, file_envelope_sha256="aa" * 32)

    def __init__(self, root, secret, template, version=None):
        self.root, self.secret = root, secret
        self.table = deepcopy(template)
        self.catalog = self.table.policy.return_value
        self.files = self.table.file_inventory.return_value["file_generations"]
        self.files[0]["version"] = version
        self.plan = rewrap_plan(self.table, secret, "file", "new")
        tables = root / "embedded/tables"
        self.source = tables / managed._filename(2, version)
        self.source.write_bytes(b"source")
        self.candidate = tables / managed._filename(2, self.receipt["version"])
        self.calls, self.caps = [], []
        self.table.rewrap_key.side_effect = self.rewrap
        self.after = lambda phase: None

    @contextmanager
    def opened(self, directory, mount, options, secret, check_current, *, store_pin):
        assert directory == self.root and secret == self.secret
        check_current()
        yield SimpleNamespace(protected_table=lambda name: self.table)
        store_pin.confirm_active_close()
        check_current()

    def reserve(self, *, present=True, sealed=True):
        version = self.plan["version"]
        self.catalog["file_rewrap"] = dict(
            operation_id=list(bytes.fromhex(self.key)),
            file_id=[171] * 16,
            source_fenced=True,
            published=False,
            source_version=None if version is None else list(bytes.fromhex(version)),
            successor=dict(version=[238] * 16, wrapping_key_id="new"),
            verified_envelope_sha256=[170] * 32 if sealed else None,
        )
        self.files.append(
            dict(
                role="pending",
                version="ee" * 16,
                presence="file" if present else "missing",
            )
        )
        self.source.write_bytes(b"fenced")
        if present:
            self.candidate.write_bytes(b"sealed")

    @property
    def retained(self):
        return self.catalog["retired_generations"]["files"][0]

    def rewrap(
        self,
        scope,
        key,
        *,
        operator_secret,
        timeout_ms,
        operation_id,
        cancel=False,
        max_file_bytes=None,
        stage_only=False,
        verified_successor=None,
    ):
        assert scope == "file" and key == "new" and operator_secret == self.secret
        assert operation_id == self.key and 0 < timeout_ms <= 60_000
        job = self.catalog.get("file_rewrap")
        if cancel:
            assert (
                not stage_only and verified_successor is None and not job["published"]
            )
            self.calls.append("cancel")
            if self.candidate.exists():
                cancel_installed_rewrap(self.catalog, self.files)
            else:
                self.files.pop()
                del self.catalog["file_rewrap"]
            self.source.write_bytes(b"source")
        else:
            self.caps.append(max_file_bytes)
            if verified_successor is None:
                assert stage_only
                self.calls.append("stage")
                if job is None:
                    self.reserve()
                else:
                    assert job["verified_envelope_sha256"] is None
                    if not self.candidate.exists():
                        self.candidate.write_bytes(b"sealed")
                    self.files[1]["presence"] = "file"
                    job["verified_envelope_sha256"] = [170] * 32
            elif stage_only:
                assert verified_successor == self.receipt and not job["published"]
                self.calls.append("verify")
            else:
                assert verified_successor == self.receipt
                self.calls.append("publish")
                if job is None:
                    return False  # The previous reply was lost after cutover.
                if not job["published"]:
                    publish_rewrap(
                        self.table,
                        dict(
                            operation_id=operation_id,
                            verified_successor=verified_successor,
                            stage_only=stage_only,
                        ),
                        retain_fence=True,
                    )
                    self.after("fenced")
                self.candidate.write_bytes(b"active")
                del self.catalog["file_rewrap"]
        self.after(self.calls[-1])
        return True


@pytest.fixture
def file_rewrap(staged_copy, rewrap_table, monkeypatch):
    plan = staged_copy.plan
    spec = plan["spec"]
    secret = Path(spec["operator_secret"]).read_bytes()
    h = RewrapStore(Path(spec["directory"]), secret, rewrap_table, version="bc" * 16)
    spec["plan"] = h.plan
    plan["operation"] = "rewrap"
    h.key = plan["operation_id"]
    plan["limits"]["max_bytes"] = 12
    h.limits = plan["limits"]
    checkpoint = staged_copy.source.with_name(h.key + ".json")
    controller = os.urandom(32)
    monkeypatch.setattr(lifecycle, "open_offline", h.opened)

    def turn(action="advance"):
        return operations.run(
            plan,
            checkpoint,
            operator_secret=controller,
            action=action,
            deadline=time.monotonic() + 10,
            adapter=Rewrap(spec, checkpoint),
        )

    h.turn = turn
    return h


@pytest.mark.parametrize("lost", ["stage", "verify", "fenced", "publish"])
def test_file_rewrap_reconciles_lost_reply_once(file_rewrap, lost):
    h = file_rewrap
    due = {
        "stage": "execute",
        "verify": "verify",
        "fenced": "publish",
        "publish": "publish",
    }[lost]
    advance_to(h.turn, due)

    def interrupt(phase):
        if phase == lost:
            raise LostReply

    h.after = interrupt
    with pytest.raises(LostReply):
        h.turn()
    assert h.turn("status")["claimed"]
    h.after = lambda phase: None
    if due != "publish":
        approved = advance_to(h.turn, "publish")
        assert approved["evidence"]["verify"]["successor"] == h.receipt
        assert h.catalog["file_rewrap"]["published"] is False
        assert h.files[0]["role"] == "active"
    result = advance_to(h.turn, "complete")
    assert result["evidence"]["retire"]["retained"]
    assert h.source.is_file() and h.candidate.read_bytes() == b"active"
    assert h.calls.count("stage") == 1
    assert h.calls.count("verify") == (2 if due != "publish" else 1)
    assert h.calls.count("publish") == (2 if due == "publish" else 1)
    assert set(h.caps) == {6}


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "legacy",
        "source",
        "version",
        "envelope",
        "unsealed",
        "unfenced",
        "missing",
    ],
)
def test_file_rewrap_rejects_changed_stage_before_cutover(file_rewrap, fault):
    h = file_rewrap
    advance_to(h.turn, "publish")
    job = h.catalog["file_rewrap"]
    if fault == "owner":
        job["operation_id"] = [1] * 16
    elif fault == "legacy":
        del job["operation_id"]
    elif fault == "source":
        h.table.key_dependencies.return_value["key_dependencies"][
            "file_envelope_sha256"
        ] = "68" * 32
    elif fault == "version":
        job["successor"]["version"] = [221] * 16
        h.files[1]["version"] = "dd" * 16
        h.candidate.rename(h.candidate.with_name(managed._filename(2, "dd" * 16)))
    elif fault == "envelope":
        job["verified_envelope_sha256"] = [187] * 32
    elif fault == "unsealed":
        job["verified_envelope_sha256"] = None
    elif fault == "unfenced":
        job["source_fenced"] = False
    else:
        h.candidate.unlink()
        h.files[1]["presence"] = "missing"
    with pytest.raises(operations.OperationFailed) as caught:
        h.turn()
    assert isinstance(caught.value.__cause__, ValueError)
    assert h.calls == ["stage", "verify"] and not job["published"]


@pytest.mark.parametrize("installed", [False, True])
def test_file_rewrap_resumes_unsealed_copy_under_same_reservation(
    file_rewrap, installed
):
    h = file_rewrap
    advance_to(h.turn, "execute")

    def interrupt(*args, **kwargs):
        h.reserve(present=installed, sealed=False)
        raise LostReply

    h.table.rewrap_key.side_effect = interrupt
    with pytest.raises(LostReply):
        h.turn()
    h.table.rewrap_key.side_effect = h.rewrap
    job = h.catalog["file_rewrap"]
    owner = job["operation_id"]
    job["operation_id"] = [1] * 16
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert not h.calls
    job["operation_id"] = owner
    assert h.turn()["phase"] == "verify"
    assert advance_to(h.turn, "complete")["finished"]
    assert h.calls == ["stage", "verify", "publish"]


def test_file_rewrap_pins_candidate_through_cold_verification(file_rewrap):
    h = file_rewrap
    advance_to(h.turn, "verify")

    def replace(phase):
        assert phase == "verify"
        h.candidate.rename(h.root / "parked")
        h.candidate.write_bytes(b"sealed")

    h.after = replace
    with pytest.raises(operations.OperationFailed) as caught:
        h.turn()
    assert "predecessor changed" in str(caught.value.__cause__)
    assert h.calls == ["stage", "verify"] and h.files[0]["role"] == "active"


@pytest.mark.parametrize("phase", ["validate", "execute", "completion"])
def test_file_rewrap_reserves_source_and_candidate_before_copy(file_rewrap, phase):
    h = file_rewrap
    if phase == "validate":
        h.limits["max_bytes"] = 11
    else:
        advance_to(h.turn, "execute")
        if phase == "execute":
            h.source.write_bytes(b"enlarged")
        else:
            h.after = lambda _: h.candidate.write_bytes(b"oversize")
    with pytest.raises(operations.OperationFailed) as caught:
        h.turn()
    assert "byte limit" in str(caught.value.__cause__)
    assert h.calls == (["stage"] if phase == "completion" else [])
    if phase == "completion":
        h.after = lambda _: None
        assert h.turn("cancel")["phase"] == "cancel"
        assert h.turn("cancel")["evidence"]["cancel"]["cleanup_required"]


@pytest.mark.parametrize("installed", [False, True])
def test_file_rewrap_cancel_reconciles_interrupted_copy(file_rewrap, installed):
    h = file_rewrap
    advance_to(h.turn, "execute")

    def interrupt(*args, **kwargs):
        h.reserve(present=installed, sealed=False)
        raise LostReply

    h.table.rewrap_key.side_effect = interrupt
    with pytest.raises(LostReply):
        h.turn()
    h.table.rewrap_key.side_effect = h.rewrap
    assert h.turn("cancel")["phase"] == "cancel"
    assert not h.calls

    def lost(phase):
        assert phase == "cancel"
        raise LostReply

    h.after = lost
    with pytest.raises(LostReply):
        h.turn("cancel")
    if installed:
        h.retained["rewrap_operation_id"] = [0] * 16
        with pytest.raises(operations.OperationFailed):
            h.turn("cancel")
        h.retained["rewrap_operation_id"] = list(bytes.fromhex(h.key))
    else:
        h.catalog["retired_generations"] = dict(
            files=[
                dict(
                    version=[152] * 16,
                    cancelled_rewrap=True,
                    rewrap_operation_id=list(bytes.fromhex(h.key)),
                )
            ]
        )
        with pytest.raises(operations.OperationFailed) as caught:
            h.turn("cancel")
        assert "unaccounted retained file rewrap" in str(caught.value.__cause__)
        del h.catalog["retired_generations"]
    assert h.turn("pause")["paused"]
    result = h.turn("cancel")
    assert result["phase"] == "cancelled"
    assert result["evidence"]["cancel"] == dict(
        unpublished=True,
        cancelled_version=h.receipt["version"],
        retained=installed,
        cleanup_required=installed,
    )
    assert h.calls == ["cancel"] and h.candidate.exists() is installed
    assert h.source.read_bytes() == b"source"


def test_cancelled_file_rewrap_checks_retained_generation_at_receipt_sync(
    file_rewrap, monkeypatch
):
    h = file_rewrap
    advance_to(h.turn, "verify")
    assert h.turn("cancel")["phase"] == "cancel"
    assert h.calls == ["stage"]

    def exchange():
        replacement = h.candidate.with_name("retained-copy")
        replacement.write_bytes(h.candidate.read_bytes())
        replacement.replace(h.candidate)

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "cancelled", exchange)
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn("cancel")
    assert "managed predecessor changed" in str(failed.value.__cause__)
    pending = h.turn("status")
    assert pending["claimed"] and pending["phase"] == "cancel"
    assert "cancel" not in pending["evidence"]
    assert h.calls == ["stage", "cancel"]

    done = h.turn("cancel")
    assert done["phase"] == "cancelled"
    assert done["evidence"]["cancel"]["cleanup_required"] is True
    assert h.calls == ["stage", "cancel"]


def test_one_shot_cannot_take_over_a_controller_rewrap(file_rewrap):
    h = file_rewrap
    advance_to(h.turn, "verify")
    with pytest.raises(ValueError, match="different file rewrap"):
        lifecycle._rewrap_observation(h.table, h.plan, h.secret)
    h.catalog["file_rewrap"]["operation_id"] = [1] * 16
    with pytest.raises(operations.OperationFailed):
        h.turn("cancel")
    assert h.calls == ["stage"] and h.candidate.exists()


def test_field_rewrap_spends_only_remaining_publication_deadline(
    staged_copy, rewrap_table, monkeypatch
):
    scope = "field"
    h = staged_copy
    secret = Path(h.plan["spec"]["operator_secret"]).read_bytes()
    plan = rewrap_plan(rewrap_table, secret, scope, "new")
    adapter = Rewrap(dict(h.plan["spec"], plan=plan), h.source.with_suffix(".json"))
    source = digest(rewrap_table.key_dependencies.return_value)
    clock = [100.0]

    @contextmanager
    def opened(*args, **kwargs):
        clock[0] += 1
        yield SimpleNamespace(protected_table=lambda name: rewrap_table)

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(lifecycle, "open_offline", opened)
    rewrap_table.rewrap_key.side_effect = TimeoutError("interrupted native rewrap")
    ctx = operations.Context(
        h.plan["operation_id"],
        "publish",
        clock[0] + 3 + 1 / 1024,
        1,
        4 << 20,
        1 << 20,
        lambda: None,
        {"verify": {"source": source}},
        False,
        save_dispatch=lambda member, rows: None,
    )
    with pytest.raises(TimeoutError, match="interrupted native rewrap"):
        adapter.publish(ctx, dict(source=source))
    rewrap_table.rewrap_key.assert_called_once_with(
        scope, "new", operator_secret=secret, cancel=False, timeout_ms=2001
    )
    # An expired retry cannot dispatch the mutation again.
    with pytest.raises(RecoveryDeadlineExceeded):
        adapter.publish(
            replace(ctx, retry=True, deadline=clock[0] + 0.5), dict(source=source)
        )
    assert rewrap_table.rewrap_key.call_count == 1


def test_migration_rejects_large_source_at_validation(staged_copy):
    h = staged_copy
    h.source.write_bytes(b"oversized")
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert h.turn("status")["phase"] == "validate" and not h.calls


def test_migration_pins_source_before_the_first_page(staged_copy):
    h = staged_copy
    advance_to(h.turn, "execute")
    other = h.source.with_suffix(".duplicate")
    other.write_bytes(h.source.read_bytes())
    other.replace(h.source)
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert not h.calls


def test_migration_can_retain_an_oversized_stage_without_replaying(staged_copy):
    h = staged_copy
    advance_to(h.turn, "execute")
    h.payload = b"oversized"
    for _ in range(2):
        with pytest.raises(operations.OperationFailed):
            h.turn()
    assert h.calls == [1]
    receipt = h.turn("cancel")["evidence"]["cancel"]["retained_stage"]
    assert receipt["file_id"] == h.jobs[0]["file_id"]


@pytest.mark.parametrize("phase", ["copying", "publish"])
def test_migration_rechecks_candidate_size_before_next_writer(
    staged_copy, monkeypatch, phase
):
    h = staged_copy
    if phase == "copying":
        advance_to(h.turn, "execute")
        h.payload = b"oversized"
        with pytest.raises(operations.OperationFailed):
            h.turn()
        # An interrupted page may only have left a private copy reservation.
        h.jobs[0].update(state="copying", rows=0, file_sha256=None)
    else:
        advance_to(h.turn, "publish")
        tables = Path(h.plan["spec"]["directory"]) / "embedded/tables"
        stage = tables / (".antfly-protected-" + h.jobs[0]["stage_id"])
        (stage / "table.aflite").write_bytes(b"oversized")
    before = list(h.calls)
    monkeypatch.setattr(
        operations.Context,
        "before_dispatch",
        lambda self: pytest.fail("recorded a writer intent for an oversized copy"),
    )
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn()
    assert "staged migration exceeds byte limit" in str(failed.value.__cause__)
    assert h.calls == before


@pytest.mark.parametrize(
    "phase,next_phase", [("execute", "verify"), ("verify", "publish")]
)
@pytest.mark.parametrize("changed", ["stage", "provider"])
def test_single_migration_keeps_pins_through_receipt_sync(
    staged_copy, monkeypatch, phase, next_phase, changed
):
    h = staged_copy
    advance_to(h.turn, phase)
    spec = h.plan["spec"]
    events = []

    def replace_generation():
        # Identical content can pass fresh verification but cannot be
        # credited to a handle that checked a different physical file.
        if changed == "stage":
            tables = Path(spec["directory"]) / "embedded/tables"
            path = (
                tables / (".antfly-protected-" + h.jobs[0]["stage_id"]) / "table.aflite"
            )
        else:
            path = Path(spec["directory_keyring"])
        replacement = path.with_name(path.name + ".replacement")
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)
        events.append(changed)

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, next_phase, replace_generation)
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn()
    reason = (
        "migration stage changed"
        if changed == "stage"
        else "managed operation inputs changed"
    )
    assert reason in str(failed.value.__cause__)
    assert events == [changed]
    pending = h.turn("status")
    assert pending["claimed"] and pending["phase"] == phase
    assert "verify" not in pending["evidence"]
    # A sealed reservation is reconciled on a new turn without copying again.
    assert h.turn()["phase"] == next_phase
    assert h.calls.count(1) == 1


def test_migration_reconciles_a_lost_final_window_once(staged_copy, monkeypatch):
    h = staged_copy
    advance_to(h.turn, "execute")
    save = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("phase") == "verify":
            raise LostReply()
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(LostReply):
            h.turn()
    h.source.unlink()
    assert h.turn()["progress"] == {"rows": 1, "batches": 1}
    assert h.turn()["phase"] == "publish"
    assert h.calls == [1, None, None]


@pytest.mark.parametrize("adopt", [False, True])
@pytest.mark.parametrize("action", ["advance", "cancel"])
@pytest.mark.parametrize("change", ["lost", "digest", "unsealed", "owner"])
def test_migration_rechecks_sealed_reservation(staged_copy, adopt, action, change):
    h = staged_copy
    advance_to(h.turn, "verify")
    expected = "verify"
    if adopt:
        receipt = h.turn("cancel")["evidence"]["cancel"]["retained_stage"]
        h.source.unlink()
        h.plan["spec"]["retained_stage"] = receipt
        h.plan["operation_id"] = secrets.token_hex(16)
        advance_to(h.turn, "execute")
        expected = "execute"
    if change == "lost":
        h.jobs.clear()
    elif change == "digest":
        h.jobs[0]["file_sha256"] = secrets.token_hex(32)
    elif change == "owner":
        h.jobs[0]["operation_id"] = secrets.token_hex(16)
    else:
        h.jobs[0].update(state="copying", file_sha256=None)
    with pytest.raises(operations.OperationFailed):
        h.turn(action)
    if action == "cancel":
        expected = "cancel"
    assert h.calls == [1] and h.turn("status")["phase"] == expected


@pytest.mark.parametrize("adopt", [False, True])
def test_migration_rechecks_owner_after_verification(staged_copy, adopt):
    h = staged_copy
    if adopt:
        advance_to(h.turn, "verify")
        receipt = h.turn("cancel")["evidence"]["cancel"]["retained_stage"]
        h.plan["spec"]["retained_stage"] = receipt
        h.plan["operation_id"] = secrets.token_hex(16)
        # Explicit adoption can also pin a standalone, unowned stage.
        h.jobs[0]["operation_id"] = None
    advance_to(h.turn, "publish")
    h.jobs[0]["operation_id"] = secrets.token_hex(16)
    before = list(h.calls)
    for _ in range(2):
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn()
        assert "migration reservation changed" in str(failed.value.__cause__)
    assert h.calls == before


@pytest.mark.parametrize(
    ("dispatched", "expire_at"),
    [(False, None), (True, None), (True, 2), (True, 3), (True, 4)],
)
def test_migration_only_reconciles_its_own_publication(
    staged_copy, monkeypatch, dispatched, expire_at
):
    h = staged_copy
    advance_to(h.turn, "publish")
    job = h.jobs[0]
    tables = Path(h.plan["spec"]["directory"]) / "embedded/tables"
    stage = tables / (".antfly-protected-" + job["stage_id"])
    active = tables / "2.aflite"
    original = lifecycle.open_offline
    calls = []
    clock = [100.0]
    observations = []

    def observe(what):
        observations.append(what)
        if len(observations) == expire_at:
            clock[0] = 101.0

    def list_tables():
        if not active.exists():
            return []
        observe("catalog")
        return ["orders"]

    def install():
        (stage / "table.aflite").rename(active)
        stage.rmdir()
        h.jobs.clear()

    def lost(*args, **kwargs):
        assert kwargs["publish"] and kwargs["reservation"] == job
        calls.append(job["file_id"])
        install()
        raise LostReply

    @contextmanager
    def opened(*args, **kwargs):
        with original(*args, **kwargs) as db:
            db.finish_plaintext_migration = lost
            db.list_tables = list_tables
            db.protected_table = lambda name: SimpleNamespace(
                key_dependencies=lambda **kw: dict(file_id=job["file_id"]),
                file_inventory=lambda **kw: dict(
                    table_id=2,
                    file_generations=[
                        dict(role="active", version=None, presence="file")
                    ],
                ),
                policy=lambda: dict(policy=dict(table_id=2)),
            )
            yield db

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    if dispatched:
        with pytest.raises(LostReply):
            h.turn()
        if expire_at:
            # Check the installed file by name and twice by inode. An expiry
            # must stop the next read and leave the dispatch claim intact.
            original_pin = managed.StorePin.pin_cold_active

            def pin(*args):
                original_pin(*args)
                observe("pin")

            with monkeypatch.context() as patch:
                patch.setattr(time, "monotonic", lambda: clock[0])
                patch.setattr(managed.StorePin, "pin_cold_active", pin)
                with pytest.raises(operations.OperationFailed, match="deadline"):
                    h.turn(deadline=101.0)
            assert observations == ["catalog", "pin", "pin", "catalog"][:expire_at]
            status = h.turn("status")
            assert status["phase"] == "publish" and status["claimed"]
        assert advance_to(h.turn, "complete")["finished"]
        assert calls == [job["file_id"]]
    else:
        h.jobs.clear()
        with pytest.raises(operations.OperationFailed):
            h.turn()
        install()
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn()
        assert "predates writer intent" in str(failed.value.__cause__)
        assert not calls
    assert active.read_bytes() == h.payload


def migrated(case):
    turn = case.start(case.migrate)
    assert turn("plan")["phase"] == "plan"
    assert advance_to(turn, "execute")["turns"] == 2
    for rows in range(case.batch, case.count, case.batch):
        state = turn()
        assert state["phase"] == "execute"
        assert state["progress"]["rows"] == rows
    case.lose(turn, "verify")
    assert turn()["progress"]["rows"] == case.count
    assert turn()["phase"] == "publish"
    case.lose(turn, "retire")
    with pytest.raises(ValueError, match="authorized"):
        turn("cancel")
    done = advance_to(turn, "complete")
    assert turn() == done
    return done["evidence"]["publish"]["file_id"]


def test_migrate_cancel_retains_only_authenticated_stage(store):
    turn = store.start(store.migrate)
    staged = advance_to(turn, "publish")
    assert staged["evidence"]["verify"]["rows"] == store.count
    receipt = turn("cancel")["evidence"]["cancel"]["retained_stage"]
    assert receipt["file_id"] == staged["evidence"]["verify"]["file_id"]
    Path(store.migrate["source"]).unlink()
    wrong = store.start(
        store.migrate, retained_stage=dict(receipt, rows=store.count + 1)
    )
    with pytest.raises(operations.OperationFailed):
        wrong()
    resume = store.start(store.migrate, retained_stage=receipt)
    assert advance_to(resume, "complete")["progress"]["rows"] == store.count


def check_predecessor(store, **source):
    plan = dict(operation="recover", table="reports", **source)
    recover = store.start(plan)
    assert advance_to(recover, "complete")["evidence"]["retire"]["retained"]
    plan["operation"] = "retire"
    turn = store.start(plan)
    approved = advance_to(turn, "retire")["required_approval"]
    with pytest.raises(ValueError, match="approval"):
        turn()
    store.lose(turn, "complete", "--retirement-approval", approved)
    final = turn("advance", "--retirement-approval", approved)
    assert turn() == final
    evidence = final["evidence"]["retire"]
    receipt = store.root.parent / "receipt"
    receipt.touch(mode=0o600)
    receipt.write_text(json.dumps(evidence["receipt"]))
    identity = managed.store_identity(store.root, store.mount["directory_owner"])
    assert (
        lifecycle.completed_retirement(
            plan, receipt, operator_secret=store.secret, store=identity
        )
        == evidence["predecessor_plan_sha256"]
    )


def check_successor(store, key_id):
    import antfly_embedded as af
    from test_protected_tables import _proof

    for scope in ("file", "field"):
        path = Path(store.options[scope + "_keyring"])
        (key,) = (
            item
            for item in json.loads(path.read_bytes())["keys"]
            if item["id"] == key_id
        )
        path.write_text(json.dumps(dict(active=key_id, keys=[key])))
    with af.open(store.root, storage=af.Storage.DIRECTORY, **store.mount) as db:
        db.configure_protected_tables(store.options, signing_secret=store.secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        relational = store.relational
        read = _proof(
            store.secret, policy, store.roles[:1], "read", relational=relational
        )
        decrypt = _proof(
            store.secret,
            policy,
            [store.roles[0], store.roles[2]],
            "read",
            relational=relational,
        )
        for i in (0, store.count // 2, store.count - 1):
            key = f"row-{i:05d}" if relational else str(i)
            assert table.get(read, key) == ({"visits": i}, None)
            private = (
                b"binary-private-legacy-\x00\xff"
                + i.to_bytes(4, "little")
                + b"x" * 1024
                if relational
                else None
            )
            doc = (
                {"visits": i}
                if relational
                else {"visits": i, "notes": f"treatment-{i}"}
            )
            assert table.get(decrypt, key, decrypt=True) == (doc, private)


def check_staged_rewrap(store, plan, operation_id, proof):
    """Observe the actual catalog before the controller can publish."""
    with lifecycle.open_offline(
        store.root, store.mount, store.options, store.secret, lambda: None
    ) as db:
        table = db.protected_table(plan["table"])
        job = table.policy()["file_rewrap"]
        assert job["source_fenced"] and not job["published"]
        assert lifecycle._raw(job["operation_id"]).hex() == operation_id
        assert proof["cold_reopen"] and proof["successor"] == dict(
            version=lifecycle._raw(job["successor"]["version"]).hex(),
            file_envelope_sha256=lifecycle._raw(job["verified_envelope_sha256"]).hex(),
        )
        files = table.file_inventory(operator_secret=store.secret)["file_generations"]
        observed = {f["role"]: f["version"] for f in files if f["presence"] == "file"}
        assert observed["active"] == plan["version"]
        assert observed["pending"] == proof["successor"]["version"] != plan["version"]


def test_rewrap_verify_retire(store):
    import antfly_embedded as af

    current = migrated(store)
    for scope in ("field", "file"):
        with af.open(store.root, storage=af.Storage.DIRECTORY, **store.mount) as db:
            db.configure_protected_tables(store.options, signing_secret=store.secret)
            plan = rewrap_plan(
                db.protected_table("reports"), store.secret, scope, "new"
            )
            plan["table"] = "reports"
        turn = store.start(plan)
        approved = advance_to(turn, "publish")
        if scope == "file":
            check_staged_rewrap(
                store,
                plan,
                approved["plan"]["operation_id"],
                approved["evidence"]["verify"],
            )
        store.lose(turn, "retire")
        assert advance_to(turn, "complete")["evidence"]["retire"]["retained"]
    check_predecessor(
        store,
        version=plan["version"],
        expected_file_id=current,
        envelope_sha256=plan["file_envelope_sha256"],
    )
    check_successor(store, "new")


def test_rotation_cancel_verify_retire(store):
    import antfly_embedded as af

    current = migrated(store)
    plan = dict(
        rotation(), table="reports", max_rows=store.batch, expected_file_id=current
    )
    turn = store.start(dict(plan, operation_id=secrets.token_hex(16)))
    advance_to(turn, "execute")
    assert turn()["progress"]["rows"] == store.batch
    assert turn("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        turn()
    assert not turn("resume")["paused"]
    assert turn("cancel")["evidence"]["cancel"]["cancelled_version"]
    turn = store.start(plan)
    advance_to(turn, "execute")
    store.lose(turn, "execute")
    state = turn()
    assert state["progress"]["rows"] == min(store.batch, store.count)
    previous = state["progress"]["rows"]
    while state["phase"] == "execute":
        state = turn()
        current_rows = state["progress"]["rows"]
        assert 0 <= current_rows - previous <= store.batch
        previous = current_rows
    assert previous == store.count
    claim = turn()["evidence"]["verify"]["successor"]
    assert claim["rows_copied"] == store.count
    assert claim["file_id"] != current
    with af.open(store.root, storage=af.Storage.DIRECTORY, **store.mount) as db:
        db.configure_protected_tables(store.options, signing_secret=store.secret)
        table = db.protected_table("reports")
        assert lifecycle._rotation_file(table.policy(), plan) == claim["file_id"]
    store.lose(turn, "retire")
    done = advance_to(turn, "complete")
    assert done["evidence"]["publish"]["file_id"] == claim["file_id"]
    with af.open(store.root, storage=af.Storage.DIRECTORY, **store.mount) as db:
        db.configure_protected_tables(store.options, signing_secret=store.secret)
        history = db.protected_table("reports").policy()["retired_generations"]["files"]
        (prior,) = (record for record in history if record["version"] is None)
        digest = prior["keys"]["file_envelope_sha256"]
        if isinstance(digest, str):
            digest = digest.encode()
    check_predecessor(
        store,
        version=None,
        expected_file_id=claim["file_id"],
        envelope_sha256=bytes(digest).hex(),
    )
    check_successor(store, "new")


def test_bounded_migration_replays_first_window_and_cancels(store):
    turn = store.start(store.migrate)
    advance_to(turn, "execute")
    store.lose(turn, "execute")
    assert turn("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        turn()
    turn("resume")
    first = turn()
    assert first["progress"] == dict(rows=store.batch, batches=1)
    (stage,) = (store.root / "embedded/tables").glob(".antfly-protected-*")
    portable = stage / "import.aflite"
    if store.relational:
        pin = portable.stat()
        assert b"binary-private-legacy" not in portable.read_bytes()
    second = turn()
    assert second["progress"] == dict(rows=store.batch * 2, batches=2)
    if store.relational:
        assert pin.st_ino == portable.stat().st_ino
        assert pin.st_mtime_ns == portable.stat().st_mtime_ns
    assert turn("cancel")["phase"] == "cancel"
    store.lose(turn, "cancelled")
    result = turn()
    assert result["phase"] == "cancelled"
    assert result["evidence"]["cancel"]["removed"]
    assert not stage.exists() and Path(store.migrate["source"]).is_file()
    assert (
        advance_to(store.start(store.migrate), "complete")["progress"]["rows"]
        == store.count
    )


def test_bounded_migration_fences_replaced_generation(store):
    turn = store.start(store.migrate)
    advance_to(turn, "execute")
    assert turn()["progress"]["rows"] == store.batch
    if store.relational:
        (choice,) = (store.root / "embedded/tables").glob(
            ".antfly-protected-*/import.aflite"
        )
    else:
        choice = Path(store.migrate["source"])
    # Even a byte-for-byte replacement must not take over a live generation.
    duplicate = choice.with_suffix(".replacement")
    duplicate.write_bytes(choice.read_bytes())
    duplicate.replace(choice)
    with pytest.raises(operations.OperationFailed):
        turn()
    assert turn("status")["progress"]["rows"] == store.batch
    assert turn("cancel")["phase"] == "cancel"
    assert turn()["phase"] == "cancelled"


def test_native_window_rejects_invalid_row_limits(store):
    import antfly_embedded as af

    with af.open(store.root, storage=af.Storage.DIRECTORY, **store.mount) as db:
        db.configure_protected_tables(store.options, signing_secret=store.secret)
        args = {k: store.migrate[k] for k in ("source", "source_sha256", "schema")}
        for options in (
            dict(max_rows=1),
            dict(stage_only=True, max_rows=257),
            dict(stage_only=True, max_rows=True),
            dict(stage_only=True, after_rows=1),
            dict(stage_only=True, max_rows=1, after_rows=-1),
        ):
            with pytest.raises(ValueError):
                db.migrate_plaintext_table(
                    "reports", operator_secret=store.secret, **args, **options
                )
        assert db.pending_plaintext_migrations(operator_secret=store.secret) == []


def test_competing_migration_cannot_resume_or_remove_the_winning_copy(store):
    winner, loser = store.start(store.migrate), store.start(store.migrate)
    for turn in (winner, loser):
        advance_to(turn, "execute")
    store.lose(winner, "execute")
    for _ in range(2):
        with pytest.raises(operations.OperationFailed, match="rejected"):
            loser()
    assert loser("cancel")["evidence"]["cancel"] == {"unpublished": True}
    assert winner()["progress"]["rows"] == store.batch
    completed = advance_to(winner, "complete")
    assert completed["progress"]["rows"] == store.count
