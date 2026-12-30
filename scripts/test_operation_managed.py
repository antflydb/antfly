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
from pathlib import Path

import pytest

import encryption_operation as cli
from recovery import lifecycle, managed, operations
from test_managed_lifecycle import managed_operation_fixture, rewrap_plan, rotation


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
        advance_to(turn, "publish")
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
