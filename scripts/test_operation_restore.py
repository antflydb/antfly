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

"""No-overwrite, replay, failure and native managed archive coverage."""

import fcntl
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from recovery import operation_control, operation_restore as restore
from recovery import operations
from recovery.evidence import canonical_json_sha256 as digest
from recovery.key_dependency import MANAGED_CIPHERS, primary_identity
from test_operations import after_receipt_sync


class Context:
    operation_id = "91" * 16
    controller_sha256 = None
    retry = False
    dispatch_member = None
    dispatch_rows = None
    dispatched = operations.Context.dispatched
    before_dispatch = operations.Context.before_dispatch

    def save_dispatch(self, member, rows):
        assert rows is None
        self.dispatch_member = member

    max_rows = 16
    max_bytes = 64 * 1024 * 1024
    memory_bytes = 128 * 1024 * 1024

    def __init__(self):
        self.deadline = time.monotonic() + 30

    def check(self):
        if self.deadline <= time.monotonic():
            raise TimeoutError("restore deadline expired")


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _spec(root, binary):
    archive = root / "backup.afe"
    return dict(
        archive=str(archive),
        archive_size=archive.stat().st_size,
        archive_sha256=_sha(archive),
        destination=str(root / "recovered"),
        antfly=str(binary),
        archive_keyring=str(root / "archive.keys"),
        directory_keyring=str(root / "directory.keys"),
        directory_owner="recovery-drill",
        operator_secret=str(root / "operator"),
        options=str(root / "options.json"),
        checks=str(root / "checks.json"),
        checks_sha256=_sha(root / "checks.json"),
    )


def _run(adapter, ctx, phases, data=None):
    data = data or {}
    for phase in phases.split():
        ctx.phase = phase
        step = getattr(adapter, phase)(ctx, data)
        assert step.done
        if phase in {"verify", "publish", "retire", "cancel"}:
            assert step.evidence
        data = json.loads(json.dumps(step.data))
    return step


def _runner(root, spec, *, secret=None):
    state = root / "state"
    state.mkdir(mode=0o700)
    plan = dict(
        version=1,
        operation_id=Context.operation_id,
        operation="restore",
        backend="local",
        spec=spec,
        limits=dict(
            max_rows=Context.max_rows,
            memory_bytes=Context.memory_bytes,
            max_bytes=Context.max_bytes,
            concurrency=1,
        ),
    )
    checkpoint = state / (plan["operation_id"] + ".json")
    if secret is None:
        secret = os.urandom(32)

    def advance(action="advance"):
        # Each call starts from the signed on-disk intent, with no in-memory
        # adapter state left over from the preceding worker.
        return operations.run(
            plan,
            checkpoint,
            operator_secret=secret,
            adapter=restore.RestoreAdapter(spec),
            action=action,
            deadline=time.monotonic() + 30,
        )

    assert advance("plan")["phase"] == "plan"
    assert not checkpoint.exists()
    return advance


def _advance_verified(advance):
    for next_phase in ("prepare", "execute", "verify", "publish"):
        report = advance()
        assert report["phase"] == next_phase and not report["claimed"]
    assert report["progress"]["bytes"] > 0 and report["progress"]["files"] > 0
    return report


def native_restore_fixture(tmp_path, monkeypatch):
    """Create one independent managed AFE with document and relational probes."""
    import antfly_embedded as af

    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[1] / "py/packages/embedded/tests")
    )
    from test_file_encryption import write_ring
    from test_protected_tables import _migration_config, _proof, _signed_table_schema

    secret, options, _ = _migration_config(tmp_path)
    (tmp_path / "operator").write_bytes(secret)
    (tmp_path / "options.json").write_text(json.dumps(options))
    archive_key = write_ring(tmp_path / "archive.keys")
    write_ring(tmp_path / "directory.keys")
    checks = {"version": 2, "tables": ["reports", "vitals"], "probes": []}
    grants = {}
    with af.open(tmp_path / "source", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        for name in checks["tables"]:
            relational = name == "vitals"
            roles, schema = _signed_table_schema(relational)
            db.create_table(name, schema)
            table = db.protected_table(name)
            policy = table.policy()["policy"]
            grants[name] = (policy, roles, relational)
            write = _proof(secret, policy, roles[1:2], "write", relational=relational)
            read = _proof(secret, policy, roles[:1], "read", relational=relational)
            decrypt = _proof(secret, policy, roles[::2], "read", relational=relational)
            if relational:
                table.put(write, "x", {"visits": 1}, private_bytes=b"private\x00")
                retrieve = table.get_columns
            else:
                table.put(write, "x", {"title": "open", "notes": "private"})
                retrieve = table.get
            visible, _ = retrieve(read, "x")
            complete, private = retrieve(decrypt, "x", decrypt=True)
            (tmp_path / f"{name}.read").write_bytes(read)
            (tmp_path / f"{name}.decrypt").write_bytes(decrypt)
            checks["probes"].append(
                dict(
                    table=name,
                    key="x",
                    proof_file=f"{name}.decrypt",
                    public_proof_file=f"{name}.read",
                    public_sha256=digest(visible),
                    decrypted_json_sha256=digest(complete),
                    private_columns_sha256={
                        k: hashlib.sha256(v).hexdigest() for k, v in private.items()
                    }
                    if private
                    else None,
                )
            )
        db.backup_to_file(tmp_path / "backup.afe", keyring=archive_key)
    (tmp_path / "checks.json").write_text(json.dumps(checks))
    spec = _spec(tmp_path, os.environ["ANTFLY_CLI"])
    return spec, grants, secret


@pytest.mark.parametrize("finish", ("publish", "lost-reply", "cancel"))
@pytest.mark.skipif(
    not (os.getenv("ANTFLY_LIBRARY") and os.getenv("ANTFLY_CLI")),
    reason="requires an existing SDK library and packaged CLI",
)
def test_native_archive_document_and_relational(tmp_path, monkeypatch, finish):
    spec, grants, secret = native_restore_fixture(tmp_path, monkeypatch)
    from test_protected_tables import _proof

    target = Path(spec["destination"])
    advance = _runner(tmp_path, spec)
    verified = _advance_verified(advance)
    assert verified["evidence"]["verify"]["verified_probes"] == 2
    assert not target.exists()

    if finish == "cancel":
        cancelled = advance("cancel")
        assert cancelled["phase"] == "cancelled"
        assert cancelled["evidence"]["cancel"]["private_staging_retained"]
        assert not cancelled["evidence"]["cancel"]["published"]
        assert advance("cancel") == cancelled and not target.exists()
    else:
        if finish == "lost-reply":
            rename = restore._publish_new_checkpoint

            def interrupt(*args):
                rename(*args)
                raise InterruptedError

            monkeypatch.setattr(restore, "_publish_new_checkpoint", interrupt)
            with pytest.raises(operations.OperationFailed) as failure:
                advance()
            assert failure.value.report["error"] == "interrupted"
            inode = target.stat().st_ino
            with pytest.raises(ValueError, match="publication"):
                advance("cancel")

            # A prior receipt cannot substitute for newly authorized probes
            # after interrupted publication. The deployed grants are short-lived.
            grant = tmp_path / "reports.decrypt"
            policy, roles, relational = grants["reports"]
            grant.write_bytes(
                _proof(secret, policy, roles[1:2], "write", relational=relational)
            )
            with pytest.raises(operations.OperationFailed) as revoked:
                advance()
            assert revoked.value.report["error"] == "rejected"
            assert target.stat().st_ino == inode
            grant.write_bytes(
                _proof(secret, policy, roles[::2], "read", relational=relational)
            )
        published = advance()
        assert published["phase"] == "retire"
        assert published["evidence"]["publish"]["verified_probes"] == 2
        if finish == "lost-reply":
            assert inode == target.stat().st_ino
        receipt = advance()
        assert receipt["phase"] == "complete"
        assert receipt["evidence"]["retire"]["published"]
        assert not receipt["evidence"]["retire"]["source_retired"]
        assert not receipt["evidence"]["retire"]["private_staging_retained"]
        assert (target / "directory.key").is_file()
        assert advance() == advance("status") == receipt
    assert _sha(Path(spec["archive"])) == spec["archive_sha256"]


def _managed_row():
    row = dict(
        file_id="11" * 16,
        policy_id="22" * 16,
        file_wrapping_key_id="file-wrapping",
        field_wrapping_key_id="field-wrapping",
        **dict.fromkeys(MANAGED_CIPHERS, "aes256-gcm"),
    )
    pair = row["key_dependencies"] = dict(
        kind="document",
        primary_binding="33" * 32,
        file_envelope_sha256="44" * 32,
        field_envelope_sha256="55" * 32,
    )
    for role in ("file", "field"):
        scope, _, member = primary_identity(
            dict(pair, file_id=row["file_id"]), "primary_" + role
        )
        pair[role] = dict(
            version=1,
            revision=2 if role == "file" else 1,
            role=role,
            scope=scope,
            member=member,
            key_reference=row[role + "_wrapping_key_id"],
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        )
    return row


@pytest.fixture
def harness(tmp_path, monkeypatch):
    for name in (
        "archive.keys",
        "directory.keys",
        "file.keys",
        "field.keys",
        "operator",
        "grant",
        "public",
    ):
        marker = "private-test-material-" + name * 10
        (tmp_path / name).write_text(marker[:32] if name == "operator" else marker)
    (tmp_path / "options.json").write_text(
        json.dumps(dict(file_keyring="file.keys", field_keyring="field.keys"))
    )
    probe = dict(
        table="docs",
        key="row",
        proof_file="grant",
        public_proof_file="public",
        public_sha256="88" * 32,
        decrypted_json_sha256="99" * 32,
        private_columns_sha256=None,
    )
    (tmp_path / "checks.json").write_text(
        json.dumps(dict(version=2, tables=["docs"], probes=[probe]))
    )
    (tmp_path / "backup.afe").write_bytes(b"archive")
    spec = _spec(tmp_path, sys.executable)
    ctx = Context()
    adapter = restore.RestoreAdapter(spec)
    h = SimpleNamespace(ctx=ctx, adapter=adapter, spec=spec, attempts=[], opened=[])
    h.header = dict(
        format="afe",
        size_bytes=7,
        sha256=spec["archive_sha256"],
        payload_format="managed_embedded",
        manifest_bytes=4,
        payload_bytes=20,
        stream_id="ab" * 16,
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id="historical-9",
        key_dependency=dict(
            version=1,
            role="backup_stream",
            scope="antfly/backup-stream-key/v1",
            member="ab" * 16,
            revision=1,
            key_reference="historical-9",
            key_version=None,
            cipher="aes256-gcm",
            recovery="restore_and_read",
        ),
    )
    h.proof = dict(
        tables=[_managed_row()],
        directory_key_required=True,
        wrong_directory_owner_rejected=True,
        verified_probe_count=1,
    )

    def verify(*args):
        assert args[-2:] == ("--max-expanded-bytes", ctx.max_bytes)
        assert args[args.index("--max-input-bytes") + 1] == 7
        return SimpleNamespace(stdout=json.dumps(h.header), returncode=0)

    def worker(
        command, timeout, *, request, scratch, memory_bytes, deadline, read_check
    ):
        assert 0 < timeout <= 30
        assert 0 < memory_bytes <= ctx.memory_bytes
        assert json.loads(request)[1] == ["docs"]
        assert float(command[command.index("--controller-deadline") + 1]) == deadline
        assert int(command[command.index("--memory-bytes") + 1]) == memory_bytes
        assert int(command[command.index("--max-rows") + 1]) > 0
        assert int(command[command.index("--max-bytes") + 1]) > 0
        if Path(command[2]).name == "managed_restore_worker.py":
            assert read_check is None
            assert command[7] == spec["archive_sha256"]
            h.attempts.append(scratch)
            root = scratch / "database"
            root.mkdir(mode=0o700)
            (root / "directory.key").write_bytes(b"sealed")
            (root / "wal").write_bytes(b"active")
        else:
            read_check()
            h.opened.append(Path(command[3]))
        return h.proof

    def recovery_cli(*args, report_memory_bytes):
        assert 0 < report_memory_bytes <= ctx.memory_bytes
        return verify

    h.recovery_cli = restore.drills.recovery_cli
    monkeypatch.setattr(restore.drills, "recovery_cli", recovery_cli)
    monkeypatch.setattr(restore, "native_report", worker)
    h.run = lambda phases, data=None: _run(adapter, ctx, phases, data)
    return h


def test_restore_request_bounds_escaped_metadata_before_encoding(harness, monkeypatch):
    h = harness
    h.ctx.memory_bytes = 4 << 20
    options_path = Path(h.spec["options"])
    options = json.loads(options_path.read_bytes())
    # This compact UTF-8 input fits the metadata limit, but its ASCII JSON
    # representation exceeds the worker's entire input budget.
    options["description"] = "\U00010000" * 50_000
    raw = json.dumps(options, ensure_ascii=False).encode()
    assert len(raw) <= h.ctx.memory_bytes // 16
    assert len(json.dumps(options)) > h.ctx.memory_bytes // 8
    options_path.write_bytes(raw)
    encode = json.JSONEncoder.iterencode

    def guarded(encoder, value, *args, **kwargs):
        if (
            isinstance(value, list)
            and value
            and isinstance(value[0], dict)
            and value[0].get("description") == options["description"]
        ):
            pytest.fail("encoding oversized restore request")
        return encode(encoder, value, *args, **kwargs)

    monkeypatch.setattr(json.JSONEncoder, "iterencode", guarded)
    with pytest.raises(ValueError, match="restore request exceeds memory budget"):
        h.run("validate")
    assert not h.attempts


def test_managed_archive_reader_stops_during_preflight(harness, monkeypatch):
    from recovery import native

    ctx = harness.ctx
    stopped = False

    def reader(command, *, read_check, deadline, **kwargs):
        nonlocal stopped
        assert command[1:3] == ["backup", "verify"]
        assert deadline == ctx.deadline
        stopped = True
        read_check()
        pytest.fail("archive reader ignored cancellation")

    with monkeypatch.context() as patch:
        patch.setattr(native, "_bounded_report", reader)
        patch.setattr(restore.drills, "recovery_cli", harness.recovery_cli)
        with (
            pytest.raises(InterruptedError, match="withdrawn"),
            operation_control.admitted(
                ctx.deadline,
                dict(
                    max_rows=ctx.max_rows,
                    max_bytes=ctx.max_bytes,
                    memory_bytes=ctx.memory_bytes,
                    concurrency=1,
                ),
                cancelled=lambda: stopped,
            ),
        ):
            harness.run("validate")
    assert not harness.attempts and not Path(harness.spec["destination"]).exists()
    harness.run("validate")


@pytest.mark.parametrize("boundary", ["open", "configure", "inventory"])
@pytest.mark.parametrize("stage", ["cold", "import", "reopen"])
def test_withdrawn_cold_read_closes_before_next_sdk_call(
    harness, monkeypatch, boundary, stage
):
    from contextlib import contextmanager
    from unittest.mock import Mock

    import managed_restore_worker as worker

    af = Mock()
    db = Mock()
    calls = []

    @contextmanager
    def opened(*args, **kwargs):
        calls.append("open")
        try:
            yield db
        finally:
            calls.append("close")

    af.open = opened
    db.configure_protected_tables.side_effect = lambda *a, **kw: calls.append(
        "configure"
    )
    monkeypatch.setitem(sys.modules, "antfly_embedded", af)
    monkeypatch.setattr(worker, "check_directory_access", lambda *a: [])
    monkeypatch.setattr(
        worker,
        "read_restore_request",
        lambda: ({}, ["docs"], [], {"mount": {}, "probes": []}),
    )
    monkeypatch.setattr(
        restore, "_catalog_names", lambda *a: calls.append("inventory") or {"docs"}
    )
    monkeypatch.setattr(worker, "verify_restored_tables", Mock(return_value={}))

    def inventory():
        calls.append("inventory")
        return [] if calls.count("open") == 1 else ["docs"]

    db.list_tables.side_effect = inventory
    db.import_encrypted_file.side_effect = lambda *a, **kw: calls.append("import")

    def withdrawn():
        return calls.count(boundary) == (2 if stage == "reopen" else 1)

    with (
        pytest.raises(InterruptedError, match="withdrawn"),
        operation_control.admitted(
            harness.ctx.deadline,
            dict(max_rows=8, max_bytes=1 << 20, memory_bytes=4 << 20, concurrency=1),
            cancelled=withdrawn,
        ),
    ):
        if stage == "cold":
            restore._cold_read(harness.adapter.target, harness.spec["operator_secret"])
        else:
            spec = harness.spec
            worker.managed_restore(
                spec["archive"],
                spec["archive_keyring"],
                harness.adapter.parent,
                spec["operator_secret"],
                spec["archive_sha256"],
            )
    assert calls.count("import") == int(stage == "reopen")
    assert calls[-2:] == [boundary, "close"]
    worker.verify_restored_tables.assert_not_called()


@pytest.mark.parametrize("columns", [False, True])
@pytest.mark.parametrize("stop", range(1, 8))
def test_withdrawal_stops_same_row_grant_probes(harness, monkeypatch, columns, stop):
    import managed_restore_worker as worker

    class Denied(Exception):
        message = "Forbidden"

    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded.errors",
        SimpleNamespace(InvalidArgumentError=Denied),
    )
    (probe,) = harness.adapter._authority(harness.ctx).config["probes"]
    public = Path(probe["public_proof_file"]).read_bytes()
    visible = {"body": "public"}
    recovered = visible if columns else {"body": "decrypted"}
    private = {"value": b"private"} if columns else None
    probe.update(public_sha256=digest(visible), decrypted_json_sha256=digest(recovered))
    if columns:
        probe["private_columns_sha256"] = {
            "value": hashlib.sha256(b"private").hexdigest()
        }
    calls = []

    def read(proof, key, *, decrypt=False):
        assert key == probe["key"]
        calls.append((proof == public, decrypt))
        if decrypt and proof == public:
            raise Denied
        return (recovered, private) if decrypt else (visible, None)

    table = SimpleNamespace(get_columns=read) if columns else SimpleNamespace(get=read)
    db = SimpleNamespace(protected_table=lambda _: table)
    # The public denial needs another public control. The private read is
    # followed by two projections on the same handle to check its cache.
    expected = [
        (True, False),
        (True, True),
        (True, False),
        (False, False),
        (False, True),
        (False, False),
        (True, False),
    ]
    with (
        pytest.raises(InterruptedError, match="withdrawn"),
        operation_control.admitted(
            harness.ctx.deadline,
            dict(max_rows=1, max_bytes=1 << 20, memory_bytes=4 << 20, concurrency=1),
            cancelled=lambda: len(calls) >= stop,
        ),
    ):
        worker.check_managed_recovery_rows(db, [probe])
        pytest.fail("accepted a withdrawn grant read")
    assert calls == expected[:stop]


def test_worker_inherits_exact_deadline_and_rejects_unbounded_input(
    tmp_path, monkeypatch
):
    from managed_restore_worker import read_restore_request
    from recovery.evidence import RecoveryDeadlineExceeded

    ctx = Context()
    ctx.max_rows = 1
    ctx.memory_bytes = 4 << 20
    with pytest.raises(ValueError, match="missing worker deadline"):
        operation_control.worker_turn([])
    with operation_control.worker_turn(
        operation_control.worker_arguments(ctx)
    ) as budget:
        assert budget.deadline == ctx.deadline
        assert budget.memory_bytes == ctx.memory_bytes
        assert budget.max_rows == 1
        assert budget.max_bytes == ctx.max_bytes
        for raw, reason in (
            (b" " * ((ctx.memory_bytes // 8) + 1), "memory budget"),
            (b'[{}, [], [], {"probes":[{},{}]}]', "row budget"),
        ):
            with (tmp_path / "request").open("w+b") as stream:
                stream.write(raw)
                stream.seek(0)
                monkeypatch.setattr(sys, "stdin", stream)
                with pytest.raises(ValueError, match=reason):
                    read_restore_request()
    ctx.deadline = time.monotonic() - 1
    with pytest.raises(RecoveryDeadlineExceeded):
        with operation_control.worker_turn(operation_control.worker_arguments(ctx)):
            pytest.fail("expired worker started a new turn")


def test_worker_deadline_includes_wait_for_stdin_close(monkeypatch):
    from managed_restore_worker import read_restore_request
    from recovery.evidence import RecoveryDeadlineExceeded

    ctx = Context()
    reader, writer = os.pipe()
    try:
        with os.fdopen(reader, "rb") as stream:
            monkeypatch.setattr(sys, "stdin", stream)
            os.write(writer, b"[{}, [], []]")
            ctx.deadline = time.monotonic() + 0.04
            with pytest.raises(RecoveryDeadlineExceeded):
                with operation_control.worker_turn(
                    operation_control.worker_arguments(ctx)
                ):
                    read_restore_request()
    finally:
        os.close(writer)


def test_restore_requires_distinct_controller_even_when_secret_copied(harness):
    h = harness
    # Reuse the fixture's inert 32-byte marker as the controller input.
    # No actual controller key needs to be written to the operator mount.
    duplicate = Path(h.spec["operator_secret"]).read_bytes()
    assert len(duplicate) == 32
    advance = _runner(h.adapter.parent, h.spec, secret=duplicate)
    with pytest.raises(operations.OperationFailed) as caught:
        advance()
    assert "independent" in str(caught.value.__cause__)
    assert advance("status")["phase"] == "validate"
    assert not h.attempts and not h.adapter.target.exists()


@pytest.mark.parametrize("finish", ["cancel", "retry"])
def test_lost_prepare_reply_flags_unclaimed_stage_for_inventory(
    harness, monkeypatch, finish
):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    assert advance()["phase"] == "prepare"
    save = operations.Cursor.save

    def lost(cursor, **fields):
        if fields.get("phase") == "execute":
            raise TimeoutError()
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lost)
        with pytest.raises(operations.OperationFailed):
            advance()
    (unknown,) = h.adapter.parent.glob(".antfly-restore-*")
    foreign = unknown / "unowned"
    foreign.write_bytes(b"preserve")
    if finish == "cancel":
        Path(h.spec["operator_secret"]).unlink()
        receipt = advance("cancel")["evidence"]["cancel"]
    else:
        for phase in ("execute", "verify", "publish", "retire", "complete"):
            report = advance()
            assert report["phase"] == phase
        receipt = report["evidence"]["retire"]
    assert receipt["unclaimed_staging_present"]
    assert not receipt["private_staging_retained"]
    assert list(h.adapter.parent.glob(".antfly-restore-*")) == [unknown]
    assert foreign.read_bytes() == b"preserve"


def test_dry_description_and_spec_are_stable(harness):
    h = harness
    h.spec["destination"] = "/other"
    description = h.adapter.describe()
    assert description.keys() == {"scope", "dependencies", "estimated", "prerequisites"}
    assert not h.adapter.target.exists() and not h.attempts
    for bad in (
        dict(archive_size=True),
        dict(destination="relative"),
        dict(destination="/path/live.restore-stage-1-2"),
        dict(destination="/path/live.antfly-generation.lock"),
        dict(archive_sha256="00" * 32),
        dict(secret="private"),
    ):
        with pytest.raises(ValueError):
            restore.RestoreAdapter(dict(h.spec, **bad))
    stage = h.run("validate prepare execute verify")
    public = json.dumps([description, stage.data, stage.evidence])
    for key in (
        "file-wrapping",
        "field-wrapping",
        "private-test-material",
        str(h.adapter.parent / "grant"),
        h.spec["operator_secret"],
    ):
        assert key not in public


@pytest.mark.parametrize(
    "change",
    [
        dict(manifest_bytes=2**64 - 1),
        dict(payload_bytes=True),
        dict(payload_format="embedded"),
        dict(sha256="ff" * 32),
        dict(key_dependency=None),
    ],
)
def test_authenticated_expansion_and_identity_before_worker(harness, change):
    h = harness
    h.header.update(change)
    with pytest.raises((ValueError, restore.drills.VerificationError)):
        h.run("validate")
    assert not h.attempts and not h.adapter.target.exists()


@pytest.mark.parametrize("finish", ["cancel", "publish"])
def test_signed_restore_runner_rechecks_claim_and_forgets_partial_attempt(
    harness, monkeypatch, finish
):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    assert advance()["phase"] == "prepare"
    assert advance()["phase"] == "execute"
    native = restore.native_report

    def interrupt(*args, **kwargs):
        native(*args, **kwargs)
        raise subprocess.TimeoutExpired("test-worker", 1)

    with monkeypatch.context() as patch:
        patch.setattr(restore, "native_report", interrupt)
        with pytest.raises(operations.OperationFailed) as failure:
            advance()
    pending = advance("status")
    assert pending == failure.value.report
    assert pending["claimed"] and pending["error"] == "deadline"
    assert pending["phase"] == "execute"
    partial = h.attempts[0] / "database/wal"
    partial.write_bytes(b"aborted")
    if finish == "cancel":
        report = advance("cancel")
        assert not h.adapter.target.exists()
        assert report["phase"] == "cancelled"
        assert report["evidence"]["cancel"]["private_staging_retained"]
        assert len(h.attempts) == 1
    else:
        assert advance()["phase"] == "verify"
        assert advance()["phase"] == "publish"
        assert advance()["phase"] == "retire"
        report = advance()
        assert report["phase"] == "complete"
        assert report["evidence"]["retire"]["private_staging_retained"]
        assert len(h.attempts) == 2
        assert (h.adapter.target / "wal").read_bytes() == b"active"
    assert advance("status") == report and partial.read_bytes() == b"aborted"
    assert "private-test-material" not in json.dumps([report, pending])


@pytest.mark.parametrize("suffix", restore.LOCK_SUFFIXES)
def test_target_generation_lease_blocks_publication_and_retirement(harness, suffix):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    _advance_verified(advance)
    target = h.adapter.target
    lock = target.with_name(target.name + suffix)
    with lock.open("a") as marker:
        fcntl.flock(marker, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with pytest.raises(operations.OperationFailed) as busy:
            advance()
        assert busy.value.report["error"] == "busy"
        assert not target.exists()
        fcntl.flock(marker, fcntl.LOCK_UN)
        assert advance()["phase"] == "retire"
        fcntl.flock(marker, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with pytest.raises(operations.OperationFailed) as busy:
            advance()
        assert busy.value.report["error"] == "busy"
    assert advance()["phase"] == "complete" and target.is_dir()


def test_execute_restarts_after_lost_reply_without_reusing_candidate(harness):
    h = harness
    checkpoint = h.run("validate prepare").data
    h.run("execute", checkpoint)
    previous = h.attempts[0] / "database"
    (previous / "wal").write_bytes(b"unfinished")
    done = h.run("execute verify publish retire", checkpoint)
    assert h.attempts[0] != h.attempts[1]
    assert done.evidence["private_staging_retained"]
    assert (previous / "wal").read_bytes() == b"unfinished"
    assert (h.adapter.target / "wal").read_bytes() == b"active"


@pytest.mark.parametrize("dispatched", [False, True])
def test_restore_only_adopts_its_own_rename(harness, monkeypatch, dispatched):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    _advance_verified(advance)
    rename = restore._publish_new_checkpoint

    def lost(*args):
        rename(*args)
        raise InterruptedError()

    def unavailable(*args):
        raise operations.ObservationUnavailable()

    with monkeypatch.context() as patch:
        if dispatched:
            patch.setattr(restore, "_publish_new_checkpoint", lost)
        else:
            patch.setattr(restore.RestoreAdapter, "_cold", unavailable)
        with pytest.raises(operations.OperationFailed) as failed:
            advance()
    if dispatched:
        assert failed.value.report["error"] == "interrupted"
        assert advance("pause")["paused"] and advance("resume")["claimed"]
        assert advance()["phase"] == "retire"
        assert advance()["phase"] == "complete"
    else:
        assert failed.value.report["error"] == "observation_unavailable"
        (h.attempts[0] / "database").rename(h.adapter.target)
        for _ in range(2):
            with pytest.raises(operations.OperationFailed) as failed:
                advance()
            assert "conflicting restore destination" in str(failed.value.__cause__)
    assert (h.adapter.target / "wal").read_bytes() == b"active"


@pytest.mark.parametrize("phase", ["prepare", "execute", "publish"])
def test_restore_expires_before_filesystem_dispatch(harness, monkeypatch, phase):
    h = harness
    before = {
        "prepare": "validate",
        "execute": "validate prepare",
        "publish": "validate prepare execute verify",
    }
    checkpoint = h.run(before[phase]).data
    baseline = set(h.adapter.parent.rglob("*"))

    with monkeypatch.context() as patch:
        if phase == "prepare":
            identity = restore._identity

            def expire_parent(path, *, private=False):
                result = identity(path, private=private)
                if path == h.adapter.parent:
                    h.ctx.deadline = 0
                return result

            patch.setattr(restore, "_identity", expire_parent)
        elif phase == "execute":
            stage = h.adapter._stage

            def expire_stage(ctx, progress):
                result = stage(ctx, progress)
                ctx.deadline = 0
                return result

            patch.setattr(h.adapter, "_stage", expire_stage)
        else:
            absent = h.adapter._absent

            def expire_after_intent():
                absent()
                if h.ctx.dispatch_member:
                    h.ctx.deadline = 0

            patch.setattr(h.adapter, "_absent", expire_after_intent)
        with pytest.raises(TimeoutError, match="restore deadline expired"):
            h.run(phase, checkpoint)
    assert not h.adapter.target.exists()
    if phase == "publish":
        assert h.ctx.dispatch_member == h.ctx.operation_id
        assert (h.attempts[0] / "database/wal").read_bytes() == b"active"
        h.ctx.retry = True
    else:
        assert set(h.adapter.parent.rglob("*")) == baseline
    h.ctx.deadline = time.monotonic() + 30
    assert h.run(phase, checkpoint).done


def test_restore_rechecks_tree_after_dispatch_intent_sync(harness, monkeypatch):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    _advance_verified(advance)
    save = operations.Cursor.save

    def drift(cursor, **fields):
        save(cursor, **fields)
        if operations._DISPATCH in fields.get("data", {}):
            # Same directory, inode and file length. The authenticated cut
            # has still changed while the writer waited for its journal.
            (h.attempts[0] / "database/wal").write_bytes(b"edited")

    monkeypatch.setattr(operations.Cursor, "save", drift)
    with pytest.raises(operations.OperationFailed) as failed:
        advance()
    assert "restore generation changed" in str(failed.value.__cause__)
    assert not h.adapter.target.exists()
    with pytest.raises(operations.OperationFailed):
        advance()
    assert not h.adapter.target.exists()


_RESTORE_TURNS = (
    ("validate", "prepare"),
    ("prepare", "execute"),
    ("execute", "verify"),
    ("verify", "publish"),
    ("publish", "retire"),
    ("retire", "complete"),
)


def _before_restore_turn(h, phase):
    advance = _runner(h.adapter.parent, h.spec)
    for step, receipt in _RESTORE_TURNS:
        if step == phase:
            return advance
        assert advance()["phase"] == receipt
    pytest.fail("unknown restore phase")


def _reject_changed_receipt(advance, monkeypatch, phase, receipt, change):
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, change)
        with pytest.raises(operations.OperationFailed) as failure:
            advance("cancel" if phase == "cancel" else "advance")
    pending = advance("status")
    assert pending == failure.value.report
    assert pending["phase"] == phase and pending["claimed"]
    assert phase not in pending["evidence"]
    return pending


@pytest.mark.parametrize("phase,receipt", _RESTORE_TURNS[:-1])
def test_restore_rechecks_grant_at_receipt_sync(harness, monkeypatch, phase, receipt):
    h = harness
    advance = _before_restore_turn(h, phase)
    grant = h.adapter.parent / "grant"
    pending = _reject_changed_receipt(
        advance, monkeypatch, phase, receipt, lambda: grant.write_bytes(b"renewed")
    )
    assert "renewed" not in json.dumps(pending)
    assert h.adapter.target.exists() is (phase == "publish")
    # A newly admitted turn may use fresh grants at the configured paths.
    # Publication may already have installed the directory before the lost
    # receipt. Reconcile the owned generation without another rename.
    with monkeypatch.context() as patch:
        if phase == "publish":
            patch.setattr(
                restore,
                "_publish_new_checkpoint",
                lambda *_: pytest.fail("second install"),
            )
        result = advance()
    assert result["phase"] == receipt
    for _ in _RESTORE_TURNS:
        if result["phase"] == "complete":
            break
        result = advance()
    assert result["phase"] == "complete"
    proof = result["evidence"]["retire"]
    assert proof["unclaimed_staging_present"] is (phase == "prepare")
    assert proof["private_staging_retained"] is (phase == "execute")
    assert len(h.attempts) == (2 if phase == "execute" else 1)


@pytest.mark.parametrize("phase,receipt", _RESTORE_TURNS[2:])
def test_restore_rechecks_tree_at_receipt_sync(harness, monkeypatch, phase, receipt):
    h = harness
    advance = _before_restore_turn(h, phase)

    def edit():
        path = (
            h.adapter.target
            if phase in ("publish", "retire")
            else h.attempts[-1] / "database"
        )
        # Preserve the directory, inode and length of the original file.
        (path / "wal").write_bytes(b"edited")

    _reject_changed_receipt(advance, monkeypatch, phase, receipt, edit)
    if phase == "execute":
        assert advance()["phase"] == "verify"
        assert (h.attempts[0] / "database/wal").read_bytes() == b"edited"
        assert (h.attempts[1] / "database/wal").read_bytes() == b"active"
    else:
        with pytest.raises(operations.OperationFailed):
            advance()


@pytest.mark.parametrize("phase,receipt", _RESTORE_TURNS)
def test_restore_rechecks_ownership_at_receipt_sync(
    harness, monkeypatch, phase, receipt
):
    h = harness
    advance = _before_restore_turn(h, phase)
    target = h.adapter.target
    conflict = target.with_name(target.name + restore._CLEANUP_SUFFIX)
    _reject_changed_receipt(advance, monkeypatch, phase, receipt, conflict.mkdir)
    conflict.rmdir()
    assert advance()["phase"] == receipt


@pytest.mark.parametrize("phase,receipt", _RESTORE_TURNS[2:-1])
def test_restore_rechecks_attempt_members_at_receipt_sync(
    harness, monkeypatch, phase, receipt
):
    h = harness
    advance = _before_restore_turn(h, phase)

    def extra():
        (h.attempts[-1] / "unexpected").write_bytes(b"foreign")

    _reject_changed_receipt(advance, monkeypatch, phase, receipt, extra)
    sidecar = h.attempts[-1] / "unexpected"
    assert sidecar.read_bytes() == b"foreign"
    sidecar.rename(h.adapter.parent / "quarantine")
    assert advance()["phase"] == receipt


@pytest.mark.parametrize("phase,receipt", _RESTORE_TURNS[-2:])
def test_restore_rechecks_lease_at_receipt_sync(harness, monkeypatch, phase, receipt):
    h = harness
    advance = _before_restore_turn(h, phase)
    target = h.adapter.target
    lock = target.with_name(target.name + restore.LOCK_SUFFIXES[0])
    _reject_changed_receipt(advance, monkeypatch, phase, receipt, lock.unlink)
    assert not lock.exists()  # Checking the receipt must be read-only.
    assert advance()["phase"] == receipt and lock.is_file()
    assert (target / "wal").read_bytes() == b"active"


def test_restore_receipt_checks_do_not_reread_payload(harness, monkeypatch):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    for _, phase in _RESTORE_TURNS:
        if phase == "complete":
            Path(h.spec["archive_keyring"]).unlink()
            (h.adapter.parent / "grant").unlink()
        with monkeypatch.context() as patch:

            def no_more_reads():
                def unexpected(*args, **kwargs):
                    pytest.fail("reread payload after receipt sync")

                patch.setattr(restore, "hash_generation", unexpected)
                patch.setattr(restore, "native_report", unexpected)

            after_receipt_sync(patch, phase, no_more_reads)
            assert advance()["phase"] == phase


def test_crash_after_exclusive_rename_before_receipt(harness, monkeypatch):
    h = harness
    verified = h.run("validate prepare execute verify")
    rename = restore._publish_new_checkpoint

    def interrupted(*args):
        rename(*args)
        raise InterruptedError

    monkeypatch.setattr(restore, "_publish_new_checkpoint", interrupted)
    with pytest.raises(InterruptedError):
        h.run("publish", verified.data)
    assert h.adapter.target.is_dir()
    with pytest.raises(ValueError, match="conflicting"):
        h.run("publish", verified.data)
    h.ctx.retry = True
    done = h.run("publish retire", verified.data)
    assert h.opened[-1] == h.adapter.target
    assert not done.evidence["private_staging_retained"]
    assert h.run("retire", done.data).evidence == done.evidence
    assert not done.evidence["source_retired"]
    assert len(h.attempts) == 1


def test_exclusive_publication_cannot_replace_an_empty_destination(
    harness, monkeypatch
):
    h = harness
    verified = h.run("validate prepare execute verify")
    rename = restore._publish_new_checkpoint

    def race(*args):
        h.adapter.target.mkdir()
        rename(*args)

    monkeypatch.setattr(restore, "_publish_new_checkpoint", race)
    with pytest.raises(FileExistsError):
        h.run("publish", verified.data)
    assert not any(h.adapter.target.iterdir())
    assert (h.attempts[0] / "database/wal").is_file()
    with pytest.raises(ValueError, match="conflicting"):
        h.run("publish", verified.data)


@pytest.mark.parametrize(
    "fault",
    ["authority", "expired", "swap", "hardlink", "tamper", "budget", "lease", "proof"],
)
def test_changed_or_untrusted_candidate_is_never_published(harness, fault):
    h = harness
    verified = h.run("validate prepare execute verify")
    root = h.attempts[0] / "database"
    if fault == "authority":
        Path(h.spec["directory_keyring"]).write_bytes(b"changed")
    elif fault == "expired":
        h.ctx.deadline = 0
    elif fault == "swap":
        root.rename(root.with_name("replaced"))
        root.mkdir()
    elif fault == "hardlink":
        os.link(root / "wal", root.parent / "linked")
    elif fault == "tamper":
        (root / "wal").write_bytes(b"edited")
    elif fault == "budget":
        h.ctx.max_bytes = 8
    elif fault == "lease":
        (root / "unexpected.aflite-lock").write_bytes(b"extra")
    else:
        h.proof["wrong_directory_owner_rejected"] = False
    with pytest.raises((ValueError, TimeoutError)):
        h.run("publish", verified.data)
    assert not h.adapter.target.exists()


def test_revocation_during_last_cold_read(harness, monkeypatch):
    h = harness
    verified = h.run("validate prepare execute verify")
    run = restore.native_report

    def revoke(*args, **kwargs):
        report = run(*args, **kwargs)
        h.ctx.deadline = 0
        return report

    monkeypatch.setattr(restore, "native_report", revoke)
    with pytest.raises(TimeoutError):
        h.run("publish", verified.data)
    assert not h.adapter.target.exists()


def test_cancel_retains_partial_worker_and_never_needs_source_keys(
    harness, monkeypatch
):
    h = harness
    prepared = h.run("validate prepare")
    run = restore.native_report

    def interrupt(*args, **kwargs):
        run(*args, **kwargs)
        raise subprocess.TimeoutExpired("restore", 1)

    monkeypatch.setattr(restore, "native_report", interrupt)
    with pytest.raises(TimeoutError):
        h.run("execute", prepared.data)
    Path(h.spec["archive_keyring"]).unlink()
    cancelled = h.run("cancel", prepared.data)
    assert cancelled.evidence["private_staging_retained"]
    assert not h.adapter.target.exists()
    assert (h.attempts[0] / "database/wal").read_bytes() == b"active"


@pytest.mark.parametrize("phase", ["cancel", "retire"])
@pytest.mark.parametrize("claimed", [True, False])
def test_restore_cleanup_rechecks_staging_at_receipt_sync(
    harness, monkeypatch, phase, claimed
):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    if phase == "cancel":
        assert advance()["phase"] == "prepare"
        assert advance()["phase"] == "execute"
        Path(h.spec["archive_keyring"]).unlink()
        action, terminal = "cancel", "cancelled"
    else:
        _advance_verified(advance)
        assert advance()["phase"] == "retire"
        action, terminal = "advance", "complete"
    (stage,) = h.adapter.parent.glob(".antfly-restore-*")
    sibling = h.adapter.parent / f".antfly-restore-{Context.operation_id}-unknown"
    changed = stage if claimed else sibling

    def add_stage():
        assert not stage.exists()
        changed.mkdir(mode=0o700)
        (changed / "unowned").write_bytes(b"foreign")

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, terminal, add_stage)
        with pytest.raises(operations.OperationFailed) as failure:
            advance(action)
    pending = advance("status")
    assert pending == failure.value.report
    assert pending["phase"] == phase and pending["claimed"]
    assert phase not in pending["evidence"]
    if claimed:
        stage.rename(sibling)
    result = advance(action)
    assert result["phase"] == terminal
    proof = result["evidence"][phase]
    assert not proof["private_staging_retained"]
    assert proof["unclaimed_staging_present"]
    assert (sibling / "unowned").read_bytes() == b"foreign"
    assert h.adapter.target.exists() is (phase == "retire")


def test_cancel_only_releases_empty_owned_stage(harness):
    h = harness
    assert not h.run("cancel").evidence["private_staging_retained"]
    prepared = h.run("validate prepare")
    stage = h.adapter.parent / prepared.data["stage"]
    assert stage.is_dir()
    cancelled = h.run("cancel", prepared.data)
    assert not cancelled.evidence["private_staging_retained"] and not stage.exists()
    assert h.run("cancel", prepared.data).evidence == cancelled.evidence


def test_cancel_rechecks_retained_attempt_at_receipt_sync(harness, monkeypatch):
    h = harness
    advance = _before_restore_turn(h, "verify")
    stage = h.attempts[-1].parent
    parked = h.adapter.parent / "quarantine"
    # Cancellation needs only the owned staging identity, even after grant
    # revocation and reuse of the destination name by another operation.
    Path(h.spec["operator_secret"]).unlink()
    (h.adapter.parent / "grant").unlink()
    h.adapter.target.mkdir()
    _reject_changed_receipt(
        advance, monkeypatch, "cancel", "cancelled", lambda: stage.rename(parked)
    )
    parked.rename(stage)
    result = advance("cancel")
    assert result["phase"] == "cancelled"
    assert result["evidence"]["cancel"]["private_staging_retained"]
    assert (h.attempts[-1] / "database/wal").read_bytes() == b"active"
    assert h.adapter.target.is_dir()


@pytest.mark.parametrize("action", ["cancel", "retire"])
def test_restore_cleanup_rechecks_released_name_after_inventory(
    harness, monkeypatch, action
):
    h = harness
    phases = (
        "validate prepare"
        if action == "cancel"
        else "validate prepare execute verify publish"
    )
    progress = h.run(phases).data
    stage = h.adapter.parent / progress["stage"]
    scan = h.adapter.has_unclaimed_stage

    def replace_stage(*args):
        assert not stage.exists()
        stage.mkdir(mode=0o700)
        (stage / "foreign").write_bytes(b"unknown")
        return scan(*args)

    with monkeypatch.context() as m:
        m.setattr(h.adapter, "has_unclaimed_stage", replace_stage)
        with pytest.raises(ValueError, match="restore (stage|cleanup receipt) changed"):
            h.run(action, progress)
    assert (stage / "foreign").read_bytes() == b"unknown"
    stage.rename(h.adapter.parent / "quarantine")
    assert not h.run(action, progress).evidence["private_staging_retained"]


def test_expired_restore_cleanup_keeps_attempt_for_retry(harness, monkeypatch):
    h = harness
    published = h.run("validate prepare execute verify publish").data
    attempt = h.attempts[-1]
    sync = os.fsync

    def expire(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), attempt.stat()):
            h.ctx.deadline = time.monotonic()

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", expire)
        with pytest.raises(TimeoutError, match="restore deadline expired"):
            h.run("retire", published)
    assert attempt.is_dir()
    h.ctx.deadline = time.monotonic() + 30
    assert not h.run("retire", published).evidence["private_staging_retained"]
    assert not attempt.exists()
    assert (h.adapter.target / "wal").read_bytes() == b"active"


@pytest.mark.parametrize("corrupt", ["replaced", "intent", "unexpected", "missing"])
def test_retire_reconciles_only_owned_empty_markers(harness, monkeypatch, corrupt):
    h = harness
    native = restore.native_report

    def track(*args, **kwargs):
        report = native(*args, **kwargs)
        if not h.opened:
            directory = h.attempts[-1]
            (directory / "database.antfly-generation.lock").touch()
            (directory / restore._CLEANUP).mkdir()
        return report

    monkeypatch.setattr(restore, "native_report", track)
    advance = _runner(h.adapter.parent, h.spec)
    _advance_verified(advance)
    assert advance()["phase"] == "retire"
    attempt = h.attempts[-1]
    marker = attempt / "database.antfly-generation.lock"
    if corrupt == "replaced":
        marker.rename(attempt.parent / "prior.lock")
        marker.touch()
        keep = marker
    elif corrupt == "intent":
        keep = attempt / restore._CLEANUP / "pending"
        keep.write_bytes(b"pending")
    elif corrupt == "unexpected":
        keep = attempt / "foreign"
        keep.write_bytes(b"retained")
    else:
        # Crash between two marker removals leaves the retry one fewer
        # generation lock to authenticate.
        marker.unlink()
        assert advance()["phase"] == "complete"
        assert not attempt.exists()
        return
    with pytest.raises(operations.OperationFailed):
        advance()
    assert marker.exists() and keep.exists()
    assert (h.adapter.target / "wal").read_bytes() == b"active"


def test_staged_import_pins_archive_generation_before_dispatch(harness):
    h = harness
    prepared = h.run("validate prepare")
    Path(h.spec["archive"]).write_bytes(b"changed")
    with pytest.raises(ValueError, match="admitted archive changed"):
        h.run("execute", prepared.data)
    assert not h.attempts and not h.adapter.target.exists()


def test_grant_replacement_during_native_check_fails_closed(harness, monkeypatch):
    h = harness
    verified = h.run("validate prepare execute verify")
    native = restore.native_report

    def replace_grant(*args, **kwargs):
        report = native(*args, **kwargs)
        (h.adapter.parent / "grant").write_bytes(b"changed")
        return report

    monkeypatch.setattr(restore, "native_report", replace_grant)
    with pytest.raises(ValueError, match="authority changed"):
        h.run("publish", verified.data)
    assert not h.adapter.target.exists()


def test_cancel_leaves_competing_destination_and_pending_cleanup_alone(harness):
    h = harness
    advance = _runner(h.adapter.parent, h.spec)
    assert advance()["phase"] == "prepare"
    assert advance()["phase"] == "execute"
    other = h.adapter.target
    cleanup = other.with_name(other.name + restore._CLEANUP_SUFFIX)
    cleanup.mkdir()
    (cleanup / "intent").write_bytes(b"prior")
    with pytest.raises(operations.OperationFailed) as pending:
        advance()
    assert pending.value.report["error"] == "rejected"
    assert not h.attempts and not other.exists()
    other.mkdir()
    (other / "file").write_bytes(b"existing")
    assert advance("cancel")["phase"] == "cancelled"
    assert (other / "file").read_bytes() == b"existing"
    assert (cleanup / "intent").read_bytes() == b"prior"
