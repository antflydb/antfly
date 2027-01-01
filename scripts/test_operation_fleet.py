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

"""Exercise the shared journal and its cold verification barriers across stores."""

import json
import os
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier, Event, get_ident
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import encryption_operation as cli
import test_operation_restore as restore_cases
from recovery import (
    lifecycle,
    managed,
    operation_control,
    operation_restore as restore,
    operations,
)
from recovery.evidence import RecoveryDeadlineExceeded
from recovery.operation_fleet import MAX_MEMBERS, FleetAdapter
from recovery.operation_managed import Migration
from recovery.operations import Step
from test_operations import after_receipt_sync
from test_managed_lifecycle import (
    managed_operation_fixture,
    rewrap_plan,
    rotation,
    rotation_job,
    rotation_source,
)
from test_operation_managed import (
    LostReply,
    RewrapStore,
    advance_to,
    check_staged_rewrap,
    rewrap_table as rewrap_fixture,
)


def _plan(kind, spec, batch, operation_id=None):
    return dict(
        version=1,
        operation=kind,
        operation_id=operation_id or secrets.token_hex(16),
        backend="local",
        limits=dict(
            max_rows=batch, max_bytes=1 << 30, memory_bytes=64 << 20, concurrency=1
        ),
        spec=spec,
    )


class Fleet:
    def __init__(self, root, stores, plans):
        self.timeout = 60
        self.state = root / "controller"
        self.state.mkdir(exist_ok=True, mode=0o700)
        self.key = root / "controller.secret"
        if not self.key.exists():
            self.key.touch(mode=0o600)
            self.key.write_bytes(os.urandom(32))
        self.members = (
            plans
            if stores is None
            else [
                _plan(
                    plan["operation"],
                    dict(
                        directory=str(store.root),
                        options=str(store.config),
                        operator_secret=str(store.operator),
                        plan=plan,
                        **store.mount,
                    ),
                    store.batch,
                    plan.get("operation_id"),
                )
                for store, plan in zip(stores, plans, strict=True)
            ]
        )
        self.keys = [m["operation_id"] for m in self.members]
        self.plan = _plan(
            self.members[0]["operation"],
            dict(members=self.members),
            max(m["limits"]["max_rows"] for m in self.members),
        )
        self.source = root / (self.plan["operation_id"] + ".plan")

    def __call__(self, action="advance", *args):
        self.source.write_text(json.dumps(self.plan))
        return cli.run(
            [
                action,
                "--state-dir",
                str(self.state),
                "--plan",
                str(self.source),
                "--controller-secret-file",
                str(self.key),
                "--timeout-seconds",
                str(self.timeout),
                *args,
            ]
        )

    def lose(self, monkeypatch, field, *args):
        original = operations.Cursor.save

        def save(cursor, **fields):
            if fields.get("data", {}).get(field):
                raise LostReply()
            return original(cursor, **fields)

        with monkeypatch.context() as m:
            m.setattr(operations.Cursor, "save", save)
            with pytest.raises(LostReply):
                self("advance", *args)
        assert self("status")["claimed"]


def _store(home):
    root = home / "live"
    (root / "embedded/tables").mkdir(parents=True)
    keyring = home / "keyring"
    keyring.write_text("{}")
    config = home / "options"
    config.write_text(
        json.dumps(dict(file_keyring=str(keyring), field_keyring=str(keyring)))
    )
    operator = home / "operator"
    operator.touch(mode=0o600)
    operator.write_bytes(os.urandom(32))
    return SimpleNamespace(
        root=root,
        batch=2,
        operator=operator,
        config=config,
        mount=dict(directory_keyring=str(keyring), directory_owner="node"),
        migrate=dict(
            operation="migrate",
            table="reports",
            source=str(home / "source"),
            source_sha256=secrets.token_hex(32),
            schema=dict(mode="protected_document"),
        ),
    )


@pytest.fixture
def fleet(tmp_path, monkeypatch):
    stores = [_store(tmp_path / label) for label in ("a", "b")]
    run = Fleet(tmp_path, stores, [s.migrate for s in stores])
    run.stores = stores
    run.stage = {k: secrets.token_hex(32) for k in run.keys}
    run.active = {}
    run.calls = []

    def step(self, ctx, state):
        k = ctx.operation_id
        run.calls.append((k, ctx.phase, ctx.retry))
        assert k in run.keys and ctx.max_rows == 2
        ctx.check()
        if ctx.phase == "execute":
            rows = min(state.get("rows", 0) + ctx.max_rows, 3)
            return Step(dict(rows=rows), done=rows == 3)
        if ctx.phase == "verify":
            assert state["rows"] == 3 and k not in run.active
            return Step(state, evidence=dict(stage=run.stage[k]))
        if ctx.phase == "publish":
            assert ctx.evidence["verify"] == dict(stage=run.stage[k])
            if k in run.active:
                assert ctx.dispatched()
            ctx.before_dispatch()
            run.active[k] = run.stage[k]
            return Step(
                dict(state, published_file_id=k),
                evidence=dict(file_id=k, active_dependencies_sha256=run.active[k]),
            )
        if ctx.phase == "retire":
            return Step(
                state,
                evidence=dict(active_dependencies_sha256=run.active[k], retained=True),
            )
        if ctx.phase == "cancel":
            return Step(state, evidence=dict(unpublished=True))
        assert ctx.phase in ("validate", "prepare")
        return Step(state)

    for phase in (*operations.PHASES, "cancel"):
        if phase != "plan":
            monkeypatch.setattr(Migration, phase, step)
    return run


def test_one_signed_slot_bounded_turns_and_lost_cutover(fleet, monkeypatch):
    first, second = fleet.keys
    preview = fleet("plan")
    assert preview["plan"]["estimated"]["members"] == 2
    assert preview["plan"]["dependencies"] == [
        f"{k}:source_sha256:{s.migrate['source_sha256']}"
        for k, s in zip(fleet.keys, fleet.stores, strict=True)
    ]
    advance_to(fleet, "execute")
    with pytest.raises(ValueError, match="changed"):
        fleet("advance", "--if-match", preview["checkpoint_sha256"])
    counters = [fleet()["progress"] for _ in range(4)]
    assert [p["rows"] for p in counters] == [2, 4, 5, 6]
    assert [p["members"] for p in counters] == [0, 0, 1, 2]
    assert [p["batches"] for p in counters] == [1, 2, 3, 4]
    assert [k for k, phase, _ in fleet.calls if phase == "execute"] == [
        first,
        second,
        first,
        second,
    ]
    assert fleet()["phase"] == "publish"
    assert not fleet.active
    fleet.lose(monkeypatch, "published")
    assert list(fleet.active) == [first]
    with pytest.raises(ValueError, match="authorized"):
        fleet("cancel")
    resumed = fleet()
    assert resumed["phase"] == "publish" and not resumed["claimed"]
    assert (first, "publish", True) in fleet.calls
    with pytest.raises(ValueError, match="authorized"):
        fleet("cancel")
    done = advance_to(fleet, "complete")
    assert fleet.active == fleet.stage
    for proof in done["evidence"].values():
        assert set(proof["receipts"]) == {first, second}
    assert list(fleet.state.glob("*.json")) == [
        fleet.state / (fleet.plan["operation_id"] + ".json")
    ]
    assert fleet() == done


def test_turns_rotate_across_uneven_members_and_retry_the_lost_window(
    fleet, monkeypatch
):
    first, second = fleet.keys
    advance_to(fleet, "execute")
    windows = []

    def execute(self, ctx, state):
        before = state.get("rows", 0)
        windows.append((ctx.operation_id, before, ctx.retry))
        total = 5 if ctx.operation_id == first else 1
        rows = min(total, before + ctx.max_rows)
        return Step(dict(rows=rows), done=rows == total)

    monkeypatch.setattr(Migration, "execute", execute)
    assert fleet()["progress"]["rows"] == 2
    fleet.lose(monkeypatch, "batches")
    assert fleet("status")["progress"] == dict(rows=2, batches=1, members=0)
    fleet("pause")
    fleet("resume")
    assert fleet()["progress"] == dict(rows=3, batches=2, members=1)
    assert fleet()["progress"]["rows"] == 5
    assert fleet()["phase"] == "verify"
    assert windows == [
        (first, 0, False),
        (second, 0, False),
        (second, 0, True),
        (first, 2, False),
        (first, 4, False),
    ]


def test_existing_completed_prefix_keeps_the_same_retry_owner(fleet, monkeypatch):
    _, second = fleet.keys
    advance_to(fleet, "execute")
    save = operations.Cursor.save

    def prefix(cursor, **fields):
        data = fields.get("data")
        if data and data.get("members") == 1:
            data.pop("execute_pending", None)
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", prefix)
        patch.setattr(Migration, "execute", lambda *args: Step(dict(rows=2)))
        assert fleet()["progress"]["members"] == 1
    fleet.lose(monkeypatch, "batches")
    assert fleet()["progress"]["rows"] == 4
    assert [c for c in fleet.calls if c[1] == "execute"] == [
        (second, "execute", False),
        (second, "execute", True),
    ]


@pytest.mark.parametrize(
    "fault", ["no_progress", "count_only", "too_many", "early_receipt"]
)
def test_child_cannot_advance_by_rotating_the_queue(fleet, monkeypatch, fault):
    before = advance_to(fleet, "execute")

    def execute(self, ctx, state):
        if fault == "no_progress":
            return Step(state, done=False)
        if fault == "count_only":
            return Step(dict(batches=1, rows=0), done=False)
        if fault == "too_many":
            return Step(dict(rows=ctx.max_rows + 1))
        return Step(dict(rows=1), done=False, evidence={"unverified": True})

    with monkeypatch.context() as patch:
        patch.setattr(Migration, "execute", execute)
        with pytest.raises(operations.OperationFailed) as failed:
            fleet()
    assert failed.value.report["progress"] == before["progress"]
    assert fleet()["progress"]["rows"] == 2
    assert fleet.calls[-1] == (fleet.keys[0], "execute", True)


@pytest.mark.parametrize("changed", [False, True])
def test_adopting_a_sealed_member_counts_rows_without_recopying(
    fleet, monkeypatch, changed
):
    receipt = dict(
        rows=99,
        table_id=2,
        file_id=secrets.token_hex(16),
        stage_id=secrets.token_hex(16),
        staged_file_sha256=secrets.token_hex(32),
    )
    fleet.members[0]["spec"]["retained_stage"] = receipt
    old = Migration.validate

    def validate(self, ctx, state):
        if ctx.operation_id == fleet.keys[0]:
            return Step(dict(adopted=receipt["file_id"]))
        return old(self, ctx, state)

    def execute(self, ctx, state):
        assert ctx.max_rows == 2 and ctx.operation_id == fleet.keys[0]
        return Step(dict(state, **dict(receipt, rows=99 + int(changed))))

    monkeypatch.setattr(Migration, "validate", validate)
    monkeypatch.setattr(Migration, "execute", execute)
    advance_to(fleet, "execute")
    if changed:
        with pytest.raises(operations.OperationFailed):
            fleet()
        assert fleet("status")["progress"]["members"] == 0
    else:
        assert fleet()["progress"] == dict(members=1, rows=99, batches=1)


def test_one_invocation_deadline_covers_every_member_and_turn(fleet, monkeypatch):
    clock = [time.monotonic()]
    deadlines = []
    first, second = fleet.keys
    validate, prepare = Migration.validate, Migration.prepare

    def count(fn):
        def step(self, ctx, state):
            deadlines.append((ctx.phase, ctx.operation_id, ctx.deadline))
            result = fn(self, ctx, state)
            clock[0] += 1
            return result

        return step

    fleet.timeout = 3
    deadline = clock[0] + fleet.timeout
    with monkeypatch.context() as patch:
        patch.setattr(time, "monotonic", lambda: clock[0])
        patch.setattr(Migration, "validate", count(validate))
        patch.setattr(Migration, "prepare", count(prepare))
        with pytest.raises(operations.OperationFailed) as failed:
            fleet("advance", "--max-turns", "8")
    assert failed.value.report["phase"] == "prepare"
    assert failed.value.report["error"] == "deadline"
    assert deadlines == [
        ("validate", first, deadline),
        ("validate", second, deadline),
        ("prepare", first, deadline),
    ]
    assert fleet()["phase"] == "execute"


def test_mixed_cancellation_keeps_unfinished_members_across_lost_replies(
    fleet, monkeypatch
):
    advance_to(fleet, "execute")
    assert fleet()["progress"]["rows"] == 2
    fleet.lose(monkeypatch, "batches")
    first, second = fleet.keys
    calls = []
    save = operations.Cursor.save

    def cancel(self, ctx, state):
        calls.append((ctx.operation_id, ctx.retry, state.get("rows", 0)))
        if ctx.operation_id == first and not state.get("releasing"):
            return Step(dict(state, releasing=True), done=False)
        return Step(state, evidence=dict(unpublished=True))

    def lost(cursor, **fields):
        if fields.get("data", {}).get("cancelled"):
            raise LostReply()
        return save(cursor, **fields)

    monkeypatch.setattr(Migration, "cancel", cancel)
    assert fleet("cancel")["phase"] == "cancel"
    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lost)
        with pytest.raises(LostReply):
            fleet("cancel")
    assert fleet("status")["claimed"]
    assert fleet("cancel")["phase"] == "cancel"
    finished = fleet()
    assert finished["phase"] == "cancelled"
    assert set(finished["evidence"]["cancel"]["receipts"]) == {first, second}
    assert calls == [
        (first, False, 2),
        (second, False, 0),
        (second, True, 0),
        (first, False, 2),
    ]
    assert not fleet.active


@pytest.mark.parametrize("limit", ["max_rows", "memory_bytes", "max_bytes"])
def test_member_limits_cannot_override_invocation_budget(fleet, limit):
    checkpoint = fleet.state / (fleet.plan["operation_id"] + ".json")
    adapter = FleetAdapter(fleet.plan, checkpoint)
    fleet.plan["limits"][limit] -= 1
    with pytest.raises(operations.OperationFailed) as caught:
        operations.run(
            fleet.plan,
            checkpoint,
            operator_secret=fleet.key.read_bytes(),
            adapter=adapter,
        )
    assert "active fleet limit" in str(caught.value.__cause__)
    assert not fleet.calls


@pytest.mark.parametrize("phase", ["validate", "execute", "verify"])
def test_managed_aggregate_footprint_is_rechecked_across_restarts(
    fleet, monkeypatch, phase
):
    fleet.plan["limits"]["max_bytes"] = 10
    for store, member in zip(fleet.stores, fleet.members, strict=True):
        member["limits"]["max_bytes"] = 10
        (store.root / "embedded/tables/2.aflite").write_bytes(b"sealed")
    old = getattr(Migration, phase)

    def measure(self, ctx, state):
        result = old(self, ctx, state)
        pin = managed.StorePin(self.spec["directory"], "node", migration=True)
        # A resumed installation and the active pin can identify the same
        # physical file. It should consume six bytes, not twelve.
        pin.pin_stage(2, "bc" * 16)
        pin.pin_cold_active(2, None)
        self.retain_pins(pin, ())
        return result

    monkeypatch.setattr(Migration, phase, measure)
    if phase != "validate":
        advance_to(fleet, phase)
    if phase == "execute":
        assert fleet()["progress"]["members"] == 0
    with pytest.raises(operations.OperationFailed) as caught:
        fleet()
    assert "fleet byte budget" in str(caught.value.__cause__)
    assert caught.value.report["phase"] == phase
    assert not fleet.active
    assert fleet("cancel")["phase"] == "cancel"
    assert fleet("cancel")["phase"] == "cancelled"


def test_each_copy_turn_reserves_every_pinned_sibling_before_dispatch(
    fleet, monkeypatch
):
    fleet.plan["limits"]["max_bytes"] = 10
    for store, member, size in zip(fleet.stores, fleet.members, (6, 4), strict=True):
        member["limits"]["max_bytes"] = 10
        (store.root / "embedded/tables/2.aflite").write_bytes(b"x" * size)
    original = Migration.execute
    budgets = []

    def measure(self, ctx, state):
        budgets.append((ctx.operation_id, ctx.max_bytes))
        assert operation_control.current().max_bytes == ctx.max_bytes
        result = original(self, ctx, state)
        pin = managed.StorePin(self.spec["directory"], "node", migration=True)
        pin.pin_stage(2, "bc" * 16)
        self.retain_pins(pin, ())
        return result

    monkeypatch.setattr(Migration, "execute", measure)
    advance_to(fleet, "verify")
    first, second = fleet.keys
    # An unseen sibling needs at least one byte. After its first page,
    # every fresh controller process must reserve the actual file size.
    assert budgets == [(first, 9), (second, 4), (first, 6), (second, 4)]


@pytest.mark.parametrize("capacity,parallel", [(128, 2), (127, 1), (64, 1)])
def test_only_cold_checks_can_overlap_within_the_fleet_budget(
    fleet, monkeypatch, capacity, parallel
):
    fleet.plan["limits"].update(concurrency=2, memory_bytes=capacity << 20)
    work = fleet("plan")["plan"]["estimated"]
    assert work["parallel_verifiers"] == parallel
    assert work["verification_groups"] == 3 - parallel
    advance_to(fleet, "verify")
    run = Migration.verify
    barrier = Barrier(parallel, timeout=5)
    calls = {}

    def check(member, ctx, state):
        assert ctx.concurrency == 1
        calls[ctx.operation_id] = (get_ident(), ctx.deadline)
        barrier.wait()
        return run(member, ctx, state)

    receipt = FleetAdapter._receipt

    def ordered_receipt(adapter, phase, receipts):
        # Parallel workers rejoin in plan order before canonical JSON
        # serialization sorts the member IDs for the signed checkpoint.
        if phase == "verify":
            assert list(receipts) == fleet.keys
        return receipt(adapter, phase, receipts)

    with monkeypatch.context() as patch:
        patch.setattr(Migration, "verify", check)
        patch.setattr(FleetAdapter, "_receipt", ordered_receipt)
        verified = fleet()
    assert verified["phase"] == "publish" and not fleet.active
    assert set(calls) == set(fleet.keys)
    assert len({v[0] for v in calls.values()}) == parallel
    assert len({v[1] for v in calls.values()}) == 1
    assert set(verified["evidence"]["verify"]["receipts"]) == set(fleet.keys)
    assert fleet("status")["evidence"]["verify"] == verified["evidence"]["verify"]
    assert fleet()["phase"] == "publish"
    assert list(fleet.active) == fleet.keys[:1]


def test_fleet_verifier_failure_drains_peers_and_retries_the_entire_barrier(
    fleet, monkeypatch
):
    fleet.plan["limits"].update(concurrency=2, memory_bytes=128 << 20)
    advance_to(fleet, "verify")
    rendezvous = Barrier(2, timeout=5)
    failed_worker = Event()
    stopped = set()
    finished = set()
    submit = ThreadPoolExecutor.submit

    def notify(pool, *args, **kwargs):
        future = submit(pool, *args, **kwargs)
        future.add_done_callback(lambda _: failed_worker.set())
        return future

    def fail(member, ctx, state):
        try:
            rendezvous.wait()
            if ctx.operation_id == fleet.keys[1]:
                raise ValueError("cold read refused")
            # Wait for the peer to unwind before the next nested SDK call.
            # These calls inherit the budget without receiving the fleet ctx.
            assert failed_worker.wait(timeout=5)
            try:
                lifecycle._native_timeout(ctx.deadline)
            except InterruptedError:
                stopped.add(ctx.operation_id)
                raise
            return Step(state, evidence=dict(stage="uncommitted"))
        finally:
            finished.add(ctx.operation_id)

    with monkeypatch.context() as patch:
        patch.setattr(ThreadPoolExecutor, "submit", notify)
        patch.setattr(Migration, "verify", fail)
        with pytest.raises(operations.OperationFailed) as failed:
            fleet()
    assert "cold read refused" in str(failed.value.__cause__)
    assert stopped == {fleet.keys[0]}
    assert finished == set(fleet.keys)
    after = fleet("status")
    assert after["phase"] == "verify" and after["claimed"]
    assert "verify" not in after["evidence"]
    assert not after["publication_started"] and not fleet.active
    retry = fleet()
    assert retry["phase"] == "publish"
    receipts = retry["evidence"]["verify"]["receipts"]
    assert receipts == {k: dict(stage=fleet.stage[k]) for k in fleet.keys}


@pytest.mark.parametrize("count", [0, True, 3, 9])
def test_fleet_rejects_unavailable_parallelism(fleet, count):
    fleet.plan["limits"]["concurrency"] = count
    with pytest.raises(ValueError):
        fleet("plan")
    assert not fleet.calls


def test_parallel_verification_lost_reply_rechecks_every_cold_input(fleet, monkeypatch):
    fleet.plan["limits"].update(concurrency=2, memory_bytes=128 << 20)
    advance_to(fleet, "verify")
    save = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("phase") == "publish":
            assert set(fields["evidence"]["verify"]["receipts"]) == set(fleet.keys)
            raise LostReply()
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(LostReply):
            fleet()
    before = fleet("status")
    assert before["phase"] == "verify" and before["claimed"]
    assert "verify" not in before["evidence"] and not fleet.active
    assert fleet("pause")["paused"]
    assert fleet("resume")["phase"] == "verify"
    checked = fleet()
    assert checked["phase"] == "publish" and not fleet.active
    for key in fleet.keys:
        assert sum(k == key and phase == "verify" for k, phase, _ in fleet.calls) == 2
    # Per-member publication still rechecks approved siblings in plan order.
    fleet.stage[fleet.keys[-1]] = secrets.token_hex(32)
    with pytest.raises(operations.OperationFailed):
        fleet()
    assert not fleet.active


def test_parallel_cold_expiry_rejects_both_receipts(fleet, monkeypatch):
    fleet.plan["limits"].update(concurrency=2, memory_bytes=128 << 20)
    advance_to(fleet, "verify")
    clock = [time.monotonic()]

    def expire():
        clock[0] += fleet.timeout + 1

    crossed = Barrier(2, action=expire, timeout=5)

    def finish(member, ctx, state):
        crossed.wait()
        return Step(state, evidence=dict(stage=fleet.stage[ctx.operation_id]))

    with monkeypatch.context() as patch:
        patch.setattr(Migration, "verify", finish)
        patch.setattr(time, "monotonic", lambda: clock[0])
        with pytest.raises(operations.OperationFailed) as failed:
            fleet()
    assert failed.value.report["error"] == "deadline"
    assert "verify" not in failed.value.report["evidence"]
    assert not fleet.active
    assert fleet()["phase"] == "publish"


def test_full_recovery_barrier_rechecks_pending_and_published(fleet):
    first, second = fleet.keys
    advance_to(fleet, "publish")
    before = fleet.stage[second]
    fleet.stage[second] = secrets.token_hex(32)
    with pytest.raises(operations.OperationFailed):
        fleet()
    assert not fleet.active
    fleet.stage[second] = before
    assert fleet()["phase"] == "publish"
    fleet.active[first] = secrets.token_hex(32)
    with pytest.raises(operations.OperationFailed):
        fleet()
    assert second not in fleet.active
    fleet.active[first] = fleet.stage[first]
    assert advance_to(fleet, "complete")["finished"]


def test_publication_digest_does_not_credit_wrong_file(fleet, monkeypatch):
    advance_to(fleet, "publish")
    publish = Migration.publish

    def wrong(self, ctx, state):
        result = publish(self, ctx, state)
        result.evidence["file_id"] = fleet.keys[1]
        return result

    monkeypatch.setattr(Migration, "publish", wrong)
    with pytest.raises(operations.OperationFailed) as caught:
        fleet()
    assert "published generation" in str(caught.value.__cause__)
    assert list(fleet.active) == [fleet.keys[0]]


def test_physical_generation_pinned_through_last_verification(fleet, monkeypatch):
    first, second = fleet.keys
    advance_to(fleet, "verify")
    old = Migration.verify
    path = fleet.stores[0].root / "embedded/tables/2.aflite"
    path.write_bytes(b"retained")

    def verify(self, ctx, state):
        result = old(self, ctx, state)
        if ctx.operation_id == first:
            pin = managed.StorePin(self.spec["directory"], "node", migration=True)
            pin.pin_predecessor(2, None, "available")
            self.retain_pins(pin, ())
        elif ctx.operation_id == second:
            path.write_bytes(b"swapped")
        return result

    monkeypatch.setattr(Migration, "verify", verify)
    with pytest.raises(operations.OperationFailed) as caught:
        fleet()
    assert "predecessor" in str(caught.value.__cause__)
    assert not fleet.active


def test_pause_and_cancel_are_per_fleet(fleet):
    advance_to(fleet, "publish")
    assert fleet("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        fleet()
    assert not fleet("resume")["paused"]
    assert fleet("cancel")["phase"] == "cancel"
    cancelled = fleet("cancel")
    assert cancelled["phase"] == "cancelled"
    assert set(cancelled["evidence"]["cancel"]["receipts"]) == set(fleet.keys)
    assert not fleet.active


def test_cancel_rechecks_adoptable_receipt_before_finalizing(fleet, monkeypatch):
    advance_to(fleet, "publish")
    store = fleet.stores[0]
    job = dict(
        table="reports",
        table_id=2,
        stage_id=secrets.token_hex(16),
        operation_id=fleet.keys[0],
        state="verified",
        file_id=secrets.token_hex(16),
        rows=3,
        source_sha256=store.migrate["source_sha256"],
        file_sha256=secrets.token_hex(32),
    )
    staged = store.root / "embedded/tables" / (".antfly-protected-" + job["stage_id"])
    staged.mkdir()
    (staged / "table.aflite").write_bytes(b"retained")

    @contextmanager
    def opened(*args, **kwargs):
        yield SimpleNamespace(
            list_tables=lambda: [], pending_plaintext_migrations=lambda **kw: [job]
        )

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    cancel = Migration.cancel

    def retain(self, ctx, state):
        if ctx.operation_id != fleet.keys[0]:
            return cancel(self, ctx, state)
        proof = dict(
            table_id=2,
            stage_id=job["stage_id"],
            staged_file_sha256=job["file_sha256"],
            file_id=job["file_id"],
            rows=3,
        )
        return Step(state, evidence=dict(unpublished=True, retained_stage=proof))

    monkeypatch.setattr(Migration, "cancel", retain)
    assert fleet("cancel")["phase"] == "cancel"
    saved = job["file_sha256"]
    job["file_sha256"] = secrets.token_hex(32)
    with pytest.raises(operations.OperationFailed):
        fleet("cancel")
    job["file_sha256"] = saved
    job["operation_id"] = fleet.keys[1]
    with pytest.raises(operations.OperationFailed):
        fleet("cancel")
    job["operation_id"] = fleet.keys[0]
    assert fleet("cancel")["phase"] == "cancelled"


@pytest.mark.parametrize(
    "change",
    ["backend", "kind", "scope", "id", "alias", "budget", "nested", "count", "secret"],
)
def test_fleet_rejects_invalid_member_before_admission(fleet, change):
    a, b = fleet.members
    if change == "backend":
        b["backend"] = "raft"
    elif change == "kind":
        b["operation"] = "rewrap"
    elif change == "scope":
        b["spec"]["plan"]["table"] = "other"
    elif change == "id":
        b["operation_id"] = a["operation_id"]
    elif change == "alias":
        b["spec"]["directory"] = a["spec"]["directory"]
    elif change == "budget":
        b["limits"]["max_rows"] += 1
    elif change == "nested":
        b["spec"] = dict(members=[a])
    elif change == "count":
        fleet.members.extend([a] * MAX_MEMBERS)
    else:
        fleet.key.write_bytes(fleet.stores[1].operator.read_bytes())
    with pytest.raises(ValueError):
        fleet()
    assert not fleet.calls


def test_cancelled_fleet_receipt_survives_volume_removal(fleet):
    advance_to(fleet, "execute")
    assert fleet("cancel")["phase"] == "cancel"
    cancelled = fleet("cancel")
    assert cancelled["finished"] and cancelled["phase"] == "cancelled"
    assert set(cancelled["evidence"]["cancel"]["receipts"]) == set(fleet.keys)
    calls = list(fleet.calls)
    original = fleet.stores[1].root
    original.rename(original.with_name("detached"))
    # A lost final reply is replayable without reopening the stores, but
    # still requires the same plan, journal authority and expected revision.
    for action in ("status", "cancel", "advance"):
        assert fleet(action, "--if-match", cancelled["checkpoint_sha256"]) == cancelled
    with pytest.raises(ValueError, match="changed since preview"):
        fleet("cancel", "--if-match", "a" * 64)
    fleet.plan["limits"]["max_bytes"] -= 1
    with pytest.raises(ValueError, match="plan changed"):
        fleet("cancel")
    fleet.plan["limits"]["max_bytes"] += 1
    fleet.key.write_bytes(os.urandom(32))
    with pytest.raises(ValueError, match="unauthenticated"):
        fleet("status")
    assert fleet.calls == calls


def test_authenticated_controls_survive_a_missing_fleet_volume(fleet):
    advance_to(fleet, "execute")
    observed = fleet()
    calls = list(fleet.calls)
    original = fleet.stores[1].root
    detached = original.rename(original.with_name("detached"))

    # The last signed progress remains available without inspecting either
    # store. Pause and resume are conditional journal controls only.
    assert fleet("status") == observed
    paused = fleet("pause", "--if-match", observed["checkpoint_sha256"])
    assert paused["wait_for"] == "resume" and paused["progress"] == observed["progress"]
    with pytest.raises(ValueError, match="changed since preview"):
        fleet("resume", "--if-match", observed["checkpoint_sha256"])
    fleet.plan["limits"]["max_bytes"] -= 1
    with pytest.raises(ValueError, match="plan changed"):
        fleet("status")
    fleet.plan["limits"]["max_bytes"] += 1
    key = fleet.key.read_bytes()
    fleet.key.write_bytes(os.urandom(32))
    with pytest.raises(ValueError, match="unauthenticated"):
        fleet("resume")
    fleet.key.write_bytes(key)
    assert fleet("status") == paused
    resumed = fleet("resume", "--if-match", paused["checkpoint_sha256"])
    assert not resumed["paused"] and resumed["turns"] == observed["turns"]
    for action in ("advance", "cancel", "plan"):
        with pytest.raises((OSError, ValueError)):
            fleet(action)
        assert fleet("status") == resumed
    assert fleet.calls == calls
    detached.rename(original)
    assert (
        fleet("advance", "--if-match", resumed["checkpoint_sha256"])["turns"]
        == observed["turns"] + 1
    )


@pytest.mark.parametrize("change", ["shrink", "reorder", "authority", "mount"])
def test_durable_membership_cannot_drift(fleet, change):
    advance_to(fleet, "publish")
    if change == "shrink":
        fleet.members.pop()
    elif change == "reorder":
        fleet.members.reverse()
    elif change == "authority":
        fleet.stores[1].operator.write_bytes(os.urandom(32))
    else:
        directory = fleet.stores[1].root
        directory.rename(directory.with_name("previous"))
        (directory / "embedded").mkdir(parents=True)
    with pytest.raises(ValueError):
        fleet()
    assert not fleet.active


def _observe(store, fn):
    import antfly_embedded as af

    with af.open(store.root, storage=af.Storage.DIRECTORY, **store.mount) as db:
        db.configure_protected_tables(store.options, signing_secret=store.secret)
        return fn(db.protected_table("reports"))


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires packaged libantfly"
)
@pytest.mark.parametrize(
    "relational", [False, True], ids=["document", "released-column"]
)
@pytest.mark.parametrize("change", ["rotate", "rewrap"])
def test_real_two_directory_recovery_and_retirement(
    tmp_path, monkeypatch, relational, change
):
    stores = []
    for name in ("a", "b"):
        home = tmp_path / name
        home.mkdir()
        stores.append(managed_operation_fixture(home, monkeypatch, relational))

    def run(plans):
        turn = Fleet(tmp_path, stores, plans)
        if change == "rotate":
            turn.plan["limits"].update(memory_bytes=128 << 20, concurrency=2)
        approved = advance_to(turn, "publish")
        if plans[0].get("scope") == "file":
            proofs = approved["evidence"]["verify"]["receipts"]
            for store, plan, key in zip(stores, plans, turn.keys, strict=True):
                check_staged_rewrap(store, plan, key, proofs[key])
        turn.lose(monkeypatch, "published")
        with pytest.raises(ValueError, match="authorized"):
            turn("cancel")
        final = advance_to(turn, "complete")
        assert turn() == final
        assert all(
            set(proof["receipts"]) == set(turn.keys)
            for proof in final["evidence"].values()
        )
        return [final["evidence"]["publish"]["receipts"][k] for k in turn.keys]

    migrated = run([s.migrate for s in stores])
    if change == "rotate":
        rotated = run(
            [
                dict(
                    rotation(),
                    table="reports",
                    max_rows=s.batch,
                    operation_id=secrets.token_hex(16),
                    expected_file_id=p["file_id"],
                )
                for s, p in zip(stores, migrated, strict=True)
            ]
        )

        def prior(table):
            history = table.policy()["retired_generations"]["files"]
            (entry,) = [e for e in history if e["version"] is None]
            return lifecycle._raw(entry["keys"]["file_envelope_sha256"]).hex()

        sources = [
            dict(
                version=None,
                expected_file_id=p["file_id"],
                envelope_sha256=_observe(s, prior),
            )
            for s, p in zip(stores, rotated, strict=True)
        ]
    else:
        for scope in ("field", "file"):
            plans = [
                dict(
                    _observe(s, lambda t: rewrap_plan(t, s.secret, scope, "new")),
                    table="reports",
                )
                for s in stores
            ]
            run(plans)
        sources = [
            dict(
                version=p["version"],
                expected_file_id=p["expected_file_id"],
                envelope_sha256=p["file_envelope_sha256"],
            )
            for p in plans
        ]

    paths = []
    for s, p in zip(stores, sources, strict=True):
        tid = _observe(s, lambda table: table.policy()["policy"]["table_id"])
        paths.append(s.root / "embedded/tables" / managed._filename(tid, p["version"]))
    run([dict(source, operation="recover", table="reports") for source in sources])
    _retire(tmp_path, monkeypatch, stores, sources, paths)


def test_cancel_rechecks_each_unlinked_migration_and_owner(tmp_path, monkeypatch):
    stores = [_store(tmp_path / label) for label in ("a", "b")]
    for store in stores:
        Path(store.migrate["source"]).write_bytes(b"plaintext")
        store.jobs = []
    turn = Fleet(tmp_path, stores, [s.migrate for s in stores])

    @contextmanager
    def opened(directory, *args, store_pin, **kwargs):
        store = next(s for s in stores if s.root == directory)

        def copy(name, schema, **request):
            stage_id = secrets.token_hex(16)
            store.stage = (
                directory / "embedded/tables" / (".antfly-protected-" + stage_id)
            )
            store.stage.mkdir()
            (store.stage / "table.aflite").write_bytes(b"copy")
            job = dict(
                table=name,
                table_id=2,
                operation_id=request["operation_id"],
                stage_id=stage_id,
                file_id=secrets.token_hex(16),
                rows=1,
                source_sha256=request["source_sha256"],
                state="copying",
                file_sha256=None,
            )
            store.jobs.append(job)
            return dict(job, verified=False)

        def cancel(name, *, file_id, operator_secret):
            assert store.jobs.pop()["file_id"] == file_id
            (store.stage / "table.aflite").unlink()
            store.stage.rmdir()

        yield SimpleNamespace(
            list_tables=lambda: [],
            migrate_plaintext_table=copy,
            pending_plaintext_migrations=lambda **kw: store.jobs,
            cancel_plaintext_copy=cancel,
        )
        store_pin.confirm_active_close()

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    advance_to(turn, "execute")
    for _ in stores:
        assert turn()["phase"] == "execute"
    for _ in stores:
        assert turn("cancel")["phase"] == "cancel"
    left, right = stores
    left.jobs[0]["operation_id"] = turn.keys[1]
    with pytest.raises(operations.OperationFailed):
        turn("cancel")
    assert left.stage.is_dir() and right.stage.is_dir()
    left.jobs[0]["operation_id"] = turn.keys[0]
    assert turn("cancel")["phase"] == "cancel"
    assert not left.stage.exists()
    left.stage.mkdir()
    with pytest.raises(operations.OperationFailed) as blocked:
        turn("cancel")
    assert "cancelled migration stage reappeared" in str(blocked.value.__cause__)
    assert right.stage.is_dir()
    left.stage.rmdir()
    final = turn("cancel")
    assert final["phase"] == "cancelled"
    assert not any(s.jobs or s.stage.exists() for s in stores)


@pytest.fixture
def rotating(tmp_path, monkeypatch):
    """Use real store pins and controller checkpoints with an in-process SDK."""
    stores = [_store(tmp_path / label) for label in ("a", "b")]
    plans = [dict(rotation(), operation_id=secrets.token_hex(16)) for _ in stores]
    turn = Fleet(tmp_path, stores, plans)
    turn.stores = stores
    for store, plan in zip(stores, plans, strict=True):
        store.table = Mock()
        store.catalog = store.table.policy.return_value = dict(policy=dict(table_id=4))
        store.files = [dict(role="active", version=None, presence="file")]
        store.table.file_inventory.return_value = dict(
            table_id=4, file_generations=store.files
        )
        store.table.key_dependencies.return_value = dict(
            file_id=plan["expected_file_id"]
        )
        store.version = secrets.token_hex(16)
        tables = store.root / "embedded/tables"
        store.source = tables / "4.aflite"
        store.source.write_bytes(b"source")
        store.candidate = tables / managed._filename(4, store.version)

        def rekey(*, s=store, p=plan, **request):
            assert request["operation_id"] == p["operation_id"]
            if request.get("cancel"):
                s.candidate.unlink()
                s.files[1].update(role="cancelled", presence="missing")
                job = s.catalog.pop("field_rekey")
                s.catalog["retired_generations"] = dict(
                    files=[
                        dict(
                            version=bytes.fromhex(s.version),
                            keys=dict(
                                file_id=bytes.fromhex(s.version),
                                file_wrapping_key_id="new",
                                field_wrapping_key_id="new",
                            ),
                            cancelled_rekey=dict(
                                operation_id=job["operation_id"],
                                source_file_id=job["source_file_id"],
                            ),
                        )
                    ]
                )
                return dict(
                    cancelled=True,
                    complete=False,
                    cleanup="removed",
                    rows_copied=0,
                    file_id=p["expected_file_id"],
                )
            if request["stage_only"]:
                if not s.candidate.exists():
                    s.candidate.write_bytes(b"candidate")
                    s.files.append(
                        dict(role="pending", version=s.version, presence="file")
                    )
                    s.catalog["field_rekey"] = rotation_job(p, s.version)
                return dict(
                    cancelled=False,
                    complete=False,
                    rows_copied=1,
                    file_id=p["expected_file_id"],
                    staged_file_id=s.version,
                )
            s.catalog.update(
                field_rekey=rotation_job(p, s.version, rows=1),
                retired_generations=dict(files=[rotation_source(p)]),
            )
            s.files[0]["role"], s.files[1]["role"] = "retired", "active"
            s.table.key_dependencies.return_value = dict(
                file_id=s.version,
                file_wrapping_key_id="new",
                field_wrapping_key_id="new",
            )
            return dict(
                cancelled=False, complete=True, rows_copied=1, file_id=s.version
            )

        store.table.rekey_field.side_effect = rekey

    @contextmanager
    def opened(directory, *args, store_pin, **kwargs):
        store = next(s for s in stores if s.root == directory)
        yield SimpleNamespace(protected_table=lambda name: store.table)
        store_pin.confirm_active_close()

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    return turn


@pytest.mark.parametrize(
    "phase,receipt",
    [
        ("validate", "prepare"),
        ("prepare", "execute"),
        ("execute", "execute"),
        ("execute", "verify"),
        ("publish", "publish"),
    ],
)
def test_rotation_rechecks_progress_at_receipt_sync(
    rotating, monkeypatch, phase, receipt
):
    turn = rotating
    left, right = turn.stores
    if phase != "validate":
        advance_to(turn, phase)
    if receipt == "verify":
        assert turn()["phase"] == "execute"
        path = right.candidate
    else:
        path = left.source if phase in ("validate", "prepare") else left.candidate
    parked = path.with_name("parked")
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, lambda: path.rename(parked))
        with pytest.raises(operations.OperationFailed) as failure:
            turn()
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == phase and pending["claimed"]
    assert "publish" not in pending["evidence"]
    parked.rename(path)
    assert turn()["phase"] == receipt
    if phase == "publish":
        assert [
            s
            for s in turn.stores
            for c in s.table.rekey_field.call_args_list
            if not c.kwargs["stage_only"]
        ] == [left]


@pytest.mark.parametrize("phase", ["execute", "verify", "publish"])
def test_rotation_rechecks_pending_bytes_before_reopening_writer(
    rotating, monkeypatch, phase
):
    turn = rotating
    for plan in [turn.plan, *turn.members]:
        plan["limits"]["max_bytes"] = 18
    advance_to(turn, phase)
    if phase == "execute":
        turn.lose(monkeypatch, "batches")
    left, right = turn.stores
    writes = left.table.rekey_field.call_count
    # The left candidate fits alone. Its sibling needs at least the six
    # bytes of the source measured before the interrupted first copy.
    left.candidate.write_bytes(b"x" * 13)
    with pytest.raises(operations.OperationFailed) as failed:
        turn()
    assert "staged rotation exceeds byte limit" in str(failed.value.__cause__)
    assert writes and left.table.rekey_field.call_count == writes
    assert left.files[0]["role"] == right.files[0]["role"] == "active"


@pytest.mark.parametrize("cohort", [False, True])
@pytest.mark.parametrize("fault", ["predecessor", "operation", "rows"])
def test_retention_rechecks_rotation_successor_and_history(rotating, cohort, fault):
    turn = rotating
    left, right = turn.stores
    if cohort:
        advance_to(turn, "publish")
        assert turn()["phase"] == "publish"
    else:
        turn.plan = turn.members[0]
        advance_to(turn, "retire")
    job = left.catalog["field_rekey"]
    original = dict(job)
    if fault == "predecessor":
        parked = left.source.rename(left.root / "removed")
    elif fault == "operation":
        job["operation_id"] = bytes.fromhex(turn.keys[1])
    else:
        job["rows_copied"] += 1
    with pytest.raises(operations.OperationFailed):
        turn()
    assert right.files[0]["role"] == "active"
    if fault == "predecessor":
        parked.rename(left.source)
    else:
        job.update(original)
    assert advance_to(turn, "complete")["finished"]


def test_dispatched_rotation_reconciles_without_second_rekey(rotating, monkeypatch):
    turn = rotating
    left, right = turn.stores
    advance_to(turn, "publish")
    turn.lose(monkeypatch, "published")
    assert left.files[1]["role"] == "active"
    calls = left.table.rekey_field.call_count
    assert turn()["phase"] == "publish"
    assert left.table.rekey_field.call_count == calls
    assert right.files[1]["role"] == "pending"
    assert advance_to(turn, "complete")["finished"]


def test_cancel_rechecks_signed_rotation_and_absence(rotating):
    turn = rotating
    left, right = turn.stores
    advance_to(turn, "verify")
    assert turn("cancel")["phase"] == "cancel"
    count = left.table.rekey_field.call_count
    record = left.catalog["retired_generations"]["files"][0]["cancelled_rekey"]
    original = record["operation_id"]
    record["operation_id"] = bytes.fromhex(turn.keys[1])
    with pytest.raises(operations.OperationFailed):
        turn("cancel")
    record["operation_id"] = original
    left.candidate.write_bytes(b"reappeared")
    with pytest.raises(operations.OperationFailed):
        turn("cancel")
    assert right.candidate.exists()
    left.candidate.unlink()
    assert turn("cancel")["phase"] == "cancelled"
    assert not right.candidate.exists()
    assert left.table.rekey_field.call_count == count


def test_rotation_cancel_rechecks_missing_sibling_at_receipt_sync(
    rotating, monkeypatch
):
    turn = rotating
    left, right = turn.stores
    advance_to(turn, "verify")
    assert turn("cancel")["phase"] == "cancel"
    assert not left.candidate.exists() and right.candidate.is_file()
    with monkeypatch.context() as patch:
        after_receipt_sync(
            patch, "cancelled", lambda: left.candidate.write_bytes(b"reappeared")
        )
        with pytest.raises(operations.OperationFailed) as failure:
            turn("cancel")
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == "cancel" and pending["claimed"]
    assert not pending["evidence"] and not right.candidate.exists()
    calls = [s.table.rekey_field.call_count for s in turn.stores]
    # A retry must reconcile the earlier cancellation before revisiting the
    # unacknowledged member. It cannot remove the unexpected generation.
    with pytest.raises(operations.OperationFailed):
        turn("cancel")
    assert left.candidate.read_bytes() == b"reappeared"
    assert calls == [s.table.rekey_field.call_count for s in turn.stores]

    # The unacknowledged SDK cancellation can confirm its own prior cleanup.
    # The acknowledged member must never receive a second dispatch.
    left.candidate.unlink()

    def confirm_absence(**request):
        assert request["cancel"] and request["operation_id"] == turn.keys[1]
        assert not right.candidate.exists()
        return dict(
            cancelled=True,
            complete=False,
            cleanup="absent",
            rows_copied=0,
            file_id=turn.members[1]["spec"]["plan"]["expected_file_id"],
        )

    right.table.rekey_field.side_effect = confirm_absence
    done = turn("cancel")
    assert done["phase"] == "cancelled" and turn("cancel") == done
    assert left.table.rekey_field.call_count == calls[0]
    assert right.table.rekey_field.call_count == calls[1] + 1


rewrap_table = rewrap_fixture


@pytest.fixture
def rewrapping(tmp_path, monkeypatch, rewrap_table):
    stores = [_store(tmp_path / label) for label in ("a", "b")]
    copies = [
        RewrapStore(s.root, s.operator.read_bytes(), rewrap_table) for s in stores
    ]
    turn = Fleet(tmp_path, stores, [c.plan for c in copies])
    turn.plan["limits"].update(max_bytes=24, memory_bytes=128 << 20, concurrency=2)
    for c, member in zip(copies, turn.members, strict=True):
        c.key = member["operation_id"]
        member["limits"]["max_bytes"] = 18
    turn.copies = copies

    def opened(directory, *args, **kwargs):
        return next(c for c in copies if c.root == directory).opened(
            directory, *args, **kwargs
        )

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    return turn


def test_rewrap_fleet_stages_every_member_before_first_publication(
    rewrapping, monkeypatch
):
    turn = rewrapping
    left, right = turn.copies
    advance_to(turn, "verify")
    assert left.calls == right.calls == ["stage"]
    approved = turn()
    assert approved["phase"] == "publish"
    for copy in turn.copies:
        proof = approved["evidence"]["verify"]["receipts"][copy.key]
        assert proof["successor"] == copy.receipt and proof["cold_reopen"]
        assert copy.catalog["file_rewrap"]["published"] is False
    # A peer whose signed seal changed must stop the first cutover.
    right.catalog["file_rewrap"]["verified_envelope_sha256"] = [188] * 32
    with pytest.raises(operations.OperationFailed):
        turn()
    assert all("publish" not in c.calls for c in turn.copies)
    right.catalog["file_rewrap"]["verified_envelope_sha256"] = [170] * 32
    turn.lose(monkeypatch, "published")
    assert left.files[0]["role"] == "retired" and right.files[0]["role"] == "active"
    assert turn()["phase"] == "publish"
    # Matching keys and versions alone do not prove who published a copy.
    left.retained["rewrap_operation_id"] = list(bytes.fromhex(right.key))
    with pytest.raises(operations.OperationFailed):
        turn()
    assert "publish" not in right.calls
    left.retained["rewrap_operation_id"] = list(bytes.fromhex(left.key))
    assert advance_to(turn, "complete")["finished"]
    for copy in turn.copies:
        # Each child allowed 18 bytes. Reserving the sibling's 12 bytes
        # and this source's 6 leaves only 6 for the staged SDK request.
        assert set(copy.caps) == {6}
        assert copy.calls.count("stage") == 1
        assert copy.source.is_file() and copy.candidate.read_bytes() == b"active"


@pytest.mark.parametrize("fault", ["owner", "missing"])
def test_cancel_rechecks_retained_file_rewrap_siblings(rewrapping, fault):
    turn = rewrapping
    left, right = turn.copies
    advance_to(turn, "verify")
    # Record both reservations before the queue revisits the first one.
    for _ in range(3):
        assert turn("cancel")["phase"] == "cancel"
    assert left.calls == ["stage", "cancel"] and right.calls == ["stage"]
    if fault == "owner":
        left.retained["rewrap_operation_id"] = list(bytes.fromhex(right.key))
    else:
        left.candidate.rename(left.root / "parked")
        left.files[1]["presence"] = "missing"
    with pytest.raises(operations.OperationFailed):
        turn("cancel")
    assert right.calls == ["stage"]
    if fault == "owner":
        left.retained["rewrap_operation_id"] = list(bytes.fromhex(left.key))
    else:
        (left.root / "parked").rename(left.candidate)
        left.files[1]["presence"] = "file"
    final = turn("cancel")
    assert final["phase"] == "cancelled"
    for copy in turn.copies:
        assert final["evidence"]["cancel"]["receipts"][copy.key]["cleanup_required"]
        assert copy.calls == ["stage", "cancel"]
        assert copy.candidate.is_file() and copy.source.read_bytes() == b"source"


def test_rewrap_fleet_reserves_both_sources_and_copies_before_writing(rewrapping):
    turn = rewrapping
    turn.plan["limits"]["max_bytes"] = 23
    with pytest.raises(operations.OperationFailed) as caught:
        turn()
    assert "byte limit" in str(caught.value.__cause__)
    assert all(not c.calls and not c.candidate.exists() for c in turn.copies)


@pytest.mark.parametrize("final", [False, True])
def test_rewrap_cancel_rechecks_retained_sibling_at_receipt_sync(
    rewrapping, monkeypatch, final
):
    turn = rewrapping
    left, right = turn.copies
    advance_to(turn, "verify")
    for _ in range(3 if final else 2):
        assert turn("cancel")["phase"] == "cancel"
    parked = left.root / "parked"
    with monkeypatch.context() as patch:
        after_receipt_sync(
            patch,
            "cancelled" if final else "cancel",
            lambda: left.candidate.rename(parked),
        )
        with pytest.raises(operations.OperationFailed) as failure:
            turn("cancel")
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == "cancel" and pending["claimed"]
    assert not pending["evidence"]
    assert left.calls == ["stage", "cancel"]
    assert right.calls == (left.calls if final else ["stage"])
    parked.rename(left.candidate)
    if not final:
        assert turn("cancel")["phase"] == "cancel"
    done = turn("cancel")
    assert done["phase"] == "cancelled" and turn("cancel") == done
    for copy in turn.copies:
        assert done["evidence"]["cancel"]["receipts"][copy.key]["cleanup_required"]
        assert copy.calls == ["stage", "cancel"] and copy.candidate.is_file()


@pytest.fixture
def historical(tmp_path, monkeypatch):
    """Exercise the real historical adapter without the native library."""
    verified, reclaimed, removed, windows = [], [], [], []
    stores = [_store(tmp_path / label) for label in ("a", "b")]
    sources = []
    paths = []
    version = secrets.token_hex(16)
    for store in stores:
        store.secret = store.operator.read_bytes()
        source = dict(
            version=None,
            expected_file_id=secrets.token_hex(16),
            envelope_sha256=secrets.token_hex(32),
        )
        sources.append(source)
        tables = store.root / "embedded/tables"
        (tables / managed._filename(2, version)).write_bytes(b"active")
        paths.append(tables / "2.aflite")
        paths[-1].write_bytes(b"retained")

    @contextmanager
    def opened(directory, mount, options, secret, check_current, *, store_pin):
        i = next(i for i, s in enumerate(stores) if s.root == directory)
        assert secret == stores[i].secret
        old = paths[i]
        envelope = bytes.fromhex(sources[i]["envelope_sha256"])

        def inventory(**kwargs):
            return dict(
                table_id=2,
                file_generations=[
                    dict(role="active", version=version, presence="file"),
                    dict(
                        role="retired",
                        version=None,
                        presence="file" if old.exists() else "missing",
                    ),
                ],
            )

        def verify(suffix, *, operator_secret, timeout_ms):
            assert suffix is None and operator_secret == secret
            assert 0 < timeout_ms <= 60_000
            windows.append(("verify", timeout_ms))
            verified.append(old)
            return old.read_bytes()

        def reclaim(suffix, *, envelope_sha256, operator_secret, timeout_ms):
            assert 0 < timeout_ms <= 60_000
            windows.append(("reclaim", timeout_ms))
            reclaimed.append(old)
            assert (
                suffix is None
                and envelope == envelope_sha256
                and operator_secret == secret
            )
            existed = old.exists()
            if existed:
                old.unlink()
                removed.append(old)
            return existed

        policy = dict(
            policy=dict(table_id=2),
            retired_generations=dict(
                files=[dict(version=None, keys=dict(file_envelope_sha256=envelope))]
            ),
        )
        table = SimpleNamespace(
            policy=lambda: policy,
            key_dependencies=lambda **kw: dict(file_id=sources[i]["expected_file_id"]),
            file_inventory=inventory,
            verify_retired_file=verify,
            reclaim_retired_file=reclaim,
        )
        check_current()
        yield SimpleNamespace(protected_table=lambda name: table)
        store_pin.confirm_active_close()
        check_current()

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    return SimpleNamespace(
        stores=stores,
        sources=sources,
        paths=paths,
        verified=verified,
        reclaimed=reclaimed,
        removed=removed,
        windows=windows,
    )


def test_retirement_verification_and_unlink_share_one_deadline(
    tmp_path, historical, monkeypatch
):
    h = historical
    plans = [dict(p, operation="retire", table="reports") for p in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    turn.plan = turn.members[0]
    approval = advance_to(turn, "retire")["required_approval"]
    args = ("--retirement-approval", approval)
    h.windows.clear()
    # Simulate a one-second cold read. A retry gets a new deadline,
    # but every dispatch during that retry shares the same window.
    monkeypatch.setattr(time, "monotonic", lambda: 100.0 + len(h.verified))
    turn.timeout = 1
    with pytest.raises(operations.OperationFailed) as caught:
        turn("advance", *args)
    assert isinstance(caught.value.__cause__, RecoveryDeadlineExceeded)
    assert not h.reclaimed and h.paths[0].exists()
    turn.timeout = 3
    assert turn("advance", *args)["finished"]
    assert h.windows == [("verify", 1000), ("verify", 3000), ("reclaim", 2000)]


@pytest.mark.parametrize("operation", ["recover", "retire"])
@pytest.mark.parametrize("cohort", [False, True], ids=["standalone", "cohort"])
def test_reserve_predecessor_before_cold_read(tmp_path, historical, operation, cohort):
    h = historical
    plans = [dict(p, operation=operation, table="reports") for p in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    # Both files fit separately, but opening them together exceeds this
    # member's budget even when the parent has room for the whole cohort.
    turn.members[0]["limits"]["max_bytes"] = 13
    if not cohort:
        turn.plan = turn.members[0]
    advance_to(turn, "execute")
    for _ in range(2):
        with pytest.raises(operations.OperationFailed) as caught:
            turn()
        assert "history exceeds byte limit" in str(caught.value.__cause__)
        assert not h.verified and not h.reclaimed
        assert all(p.is_file() for p in h.paths)
    h.paths[0].write_bytes(b"smaller")
    assert turn()["phase"] in ("execute", "verify")
    assert h.verified == [h.paths[0]] and not h.reclaimed


@pytest.mark.parametrize("cohort", [False, True], ids=["standalone", "cohort"])
def test_retirement_rechecks_bytes_after_approval(tmp_path, historical, cohort):
    h = historical
    plans = [dict(p, operation="retire", table="reports") for p in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    turn.members[0]["limits"]["max_bytes"] = 14
    if not cohort:
        turn.plan = turn.members[0]
    approval = advance_to(turn, "retire")["required_approval"]
    args = ("--retirement-approval", approval)
    if cohort:
        assert turn("advance", *args)["phase"] == "retire"  # Arm the gate.
    h.verified.clear()
    h.paths[0].write_bytes(b"over-limit")
    for _ in range(2):
        with pytest.raises(operations.OperationFailed) as caught:
            turn("advance", *args)
        assert "history exceeds byte limit" in str(caught.value.__cause__)
        assert h.paths[0] not in h.verified and not h.reclaimed
        assert all(p.is_file() for p in h.paths)


def test_parallel_history_reserves_growth_under_fleet_lock(
    tmp_path, monkeypatch, historical
):
    h = historical
    plans = [dict(p, operation="recover", table="reports") for p in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    turn.plan["limits"].update(concurrency=2, max_bytes=29, memory_bytes=128 << 20)
    for member in turn.members:
        member["limits"]["max_bytes"] = 15
    advance_to(turn, "verify")
    h.verified.clear()
    for path in h.paths:
        path.write_bytes(b"retained+")
    # Both workers receive a 15-byte allowance based on the previous
    # 14-byte observations. Only one can claim the final shared byte.
    admitted = Barrier(2, timeout=5)
    original = lifecycle.open_offline

    @contextmanager
    def opened(*args, **kwargs):
        with original(*args, **kwargs) as db:
            admitted.wait()
            yield db

    with monkeypatch.context() as m:
        m.setattr(lifecycle, "open_offline", opened)
        with pytest.raises(operations.OperationFailed) as caught:
            turn()
    assert "fleet byte budget" in str(caught.value.__cause__)
    assert len(h.verified) <= 1 and not h.reclaimed
    assert caught.value.report["progress"]["bytes"] == 28
    h.paths[0].write_bytes(b"retained")
    published = turn()
    assert published["phase"] == "publish" and published["progress"]["bytes"] == 29


@pytest.mark.parametrize("cohort", [False, True])
def test_only_dispatched_unlink_may_reconcile_absence(
    tmp_path, historical, monkeypatch, cohort
):
    h = historical
    plans = [dict(p, operation="retire", table="reports") for p in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    if not cohort:
        turn.plan = turn.members[0]
    slot = turn.state / (turn.plan["operation_id"] + ".json")
    verified = advance_to(turn, "retire")
    args = ("--retirement-approval", verified["required_approval"])
    if cohort:
        assert verified["progress"]["bytes"] == 28
        # The durable all-member gate does not authorize a missing file.
        assert turn("advance", *args)["phase"] == "retire"
        parked = h.paths[1].rename(tmp_path / "sibling")
        with pytest.raises(operations.OperationFailed):
            turn("advance", *args)
        parked.rename(h.paths[1])

    held = h.paths[0].rename(tmp_path / "prior")
    for _ in range(2):
        with pytest.raises(operations.OperationFailed) as failed:
            turn("advance", *args)
        assert failed.value.report["claimed"]
        assert (
            operations._DISPATCH not in json.loads(slot.read_bytes())["state"]["data"]
        )
        assert not h.reclaimed
    held.rename(h.paths[0])

    # Lose the reply after the actual unlink and before its receipt.
    save = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("claimed") is False and fields.get("phase") in (
            "retire",
            "complete",
        ):
            raise LostReply
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(LostReply):
            turn("advance", *args)
    assert h.reclaimed == [h.paths[0]] and not h.paths[0].exists()
    intent = json.loads(slot.read_bytes())["state"]["data"][operations._DISPATCH]
    assert intent["member"] == turn.keys[0]
    assert turn("pause")["paused"]
    resumed = turn("resume")
    assert resumed["claimed"] and resumed["required_approval"] == args[1]
    assert resumed["plan"] == verified["plan"]
    assert operations._DISPATCH not in json.dumps(resumed)
    done = turn("advance", *args)
    assert operations._DISPATCH not in json.loads(slot.read_bytes())["state"]["data"]
    if cohort:
        assert done["phase"] == "retire"
        assert done["progress"]["bytes"] == 20
        # No replay authority follows the turn cursor to the next member.
        parked = h.paths[1].rename(tmp_path / "next")
        with pytest.raises(operations.OperationFailed):
            turn("advance", *args)
        parked.rename(h.paths[1])
        done = turn("advance", *args)
        assert done["progress"]["bytes"] == 12
    assert done["phase"] == "complete"
    assert not h.paths[0].exists() and h.paths[1].exists() is not cohort


@pytest.mark.parametrize(
    "operation,phase,receipt",
    [
        ("retire", "verify", "publish"),
        ("retire", "publish", "retire"),
        ("retire", "retire", "retire"),
        ("recover", "retire", "complete"),
    ],
)
def test_historical_fleet_rechecks_predecessor_at_receipt_sync(
    tmp_path, historical, monkeypatch, operation, phase, receipt
):
    h = historical
    plans = [dict(source, operation=operation, table="reports") for source in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    prior = advance_to(turn, phase)
    if phase == "publish":
        # Only the last member's publication can request retirement approval.
        prior = turn()
        assert prior["phase"] == phase
    approval = prior.get("required_approval")
    args = ("--retirement-approval", approval) if approval else ()
    parked = tmp_path / "parked"
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, lambda: h.paths[0].rename(parked))
        with pytest.raises(operations.OperationFailed) as failure:
            turn("advance", *args)
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == phase and pending["claimed"]
    assert pending["evidence"] == prior["evidence"]
    assert pending.get("required_approval") == approval
    assert not h.reclaimed
    parked.rename(h.paths[0])
    result = turn("advance", *args)
    assert result["phase"] == receipt and not h.reclaimed


def test_retirement_rechecks_unlinked_sibling_at_receipt_sync(
    tmp_path, historical, monkeypatch
):
    h = historical
    plans = [dict(source, operation="retire", table="reports") for source in h.sources]
    turn = Fleet(tmp_path, h.stores, plans)
    approved = advance_to(turn, "retire")["required_approval"]
    args = ("--retirement-approval", approved)
    assert turn("advance", *args)["phase"] == "retire"  # Arm the approved cut.
    assert turn("advance", *args)["phase"] == "retire"  # First unlink.
    left, right = h.paths
    assert not left.exists() and right.is_file()
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "complete", lambda: left.write_bytes(b"reappeared"))
        with pytest.raises(operations.OperationFailed) as failure:
            turn("advance", *args)
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == "retire" and pending["claimed"]
    assert "retire" not in pending["evidence"] and not right.exists()
    with pytest.raises(operations.OperationFailed):
        turn("advance", *args)
    assert left.read_bytes() == b"reappeared" and h.reclaimed == h.paths
    left.unlink()
    done = turn("advance", *args)
    assert done["phase"] == "complete" and turn("status") == done
    # Only the unresolved member can confirm its already missing generation.
    assert h.reclaimed == [left, right, right]
    assert h.removed == [left, right]
    assert not any(path.exists() for path in h.paths)


def test_retirement_reconciles_each_missing_generation(
    tmp_path, monkeypatch, historical
):
    h = historical
    stores, sources, paths = h.stores, h.sources, h.paths
    plans = [dict(p, operation="recover", table="reports") for p in sources]
    # Two 6-byte primaries and two 8-byte predecessors coexist at the
    # recovery barrier. A single file fits easily in the smaller budget.
    for budget in (27, 28):
        recovery = Fleet(tmp_path, stores, plans)
        recovery.plan["limits"]["max_bytes"] = budget
        for member in recovery.members:
            member["limits"]["max_bytes"] = budget
        if budget == 27:
            advance_to(recovery, "execute")
            assert recovery()["progress"]["members"] == 1
            with pytest.raises(operations.OperationFailed) as caught:
                recovery()
            assert "fleet byte budget" in str(caught.value.__cause__)
            # The oversized sibling was never handed to the native reader.
            assert h.verified == [paths[0]] and not h.reclaimed
            assert all(p.is_file() for p in paths)
        else:
            assert advance_to(recovery, "complete")["finished"]
    _retire(tmp_path, monkeypatch, stores, sources, paths)


def _retire(tmp_path, monkeypatch, stores, sources, paths):
    plans = [dict(source, operation="retire", table="reports") for source in sources]
    turn = Fleet(tmp_path, stores, plans)
    approved = advance_to(turn, "retire")["required_approval"]
    with pytest.raises(ValueError, match="approval"):
        turn()
    args = ("--retirement-approval", approved)
    # The first approved turn only records the all-member cold barrier.
    assert turn("advance", *args)["phase"] == "retire"
    assert all(p.is_file() for p in paths)
    parked = tmp_path / "parked"
    paths[1].rename(parked)
    with pytest.raises(operations.OperationFailed):
        turn("advance", *args)
    assert paths[0].is_file()
    parked.rename(paths[1])
    turn.lose(monkeypatch, "retired", *args)
    assert not paths[0].exists() and paths[1].is_file()
    assert turn("advance", *args)["phase"] == "retire"
    assert paths[1].is_file()
    final = turn("advance", *args)
    assert final["phase"] == "complete" and not any(p.exists() for p in paths)
    for s, plan, key in zip(stores, plans, turn.keys, strict=True):
        proof = final["evidence"]["retire"]["receipts"][key]
        file = s.root.parent / "receipt"
        file.touch(mode=0o600)
        file.write_text(json.dumps(proof["receipt"]))
        identity = managed.store_identity(s.root, s.mount["directory_owner"])
        assert (
            lifecycle.completed_retirement(
                plan, file, operator_secret=s.secret, store=identity
            )
            == proof["predecessor_plan_sha256"]
        )


harness = restore_cases.harness


@pytest.fixture
def restoring(tmp_path, harness):
    other = tmp_path / "sibling"
    other.mkdir(mode=0o700)
    for name in ("grant", "public", "checks.json", "backup.afe"):
        (other / name).write_bytes((tmp_path / name).read_bytes())
    spec = dict(
        harness.spec,
        destination=str(other / "recovered"),
        archive=str(other / "backup.afe"),
        checks=str(other / "checks.json"),
    )
    plans = [
        _plan("restore", spec, harness.ctx.max_rows) for spec in (harness.spec, spec)
    ]
    for plan in plans:
        plan["limits"]["max_bytes"] = harness.ctx.max_bytes
    run = Fleet(tmp_path, None, plans)
    run.timeout = 29
    run.worker = harness
    run.targets = [Path(m["spec"]["destination"]) for m in plans]
    return run


@pytest.mark.parametrize(
    "change", ["same", "case", "input", "state", "budget", "controller"]
)
def test_restore_fleet_rejects_aliases_and_bad_authority(restoring, change):
    turn = restoring
    a, b = turn.members
    spec = b["spec"]
    if change == "same":
        spec["destination"] = a["spec"]["destination"]
    elif change == "case":
        spec["destination"] = str(turn.targets[0].with_name("RECOVERED"))
    elif change == "input":
        spec["destination"] = a["spec"]["checks"]
    elif change == "state":
        spec["destination"] = str(turn.state / "recovered")
    elif change == "budget":
        b["limits"]["max_bytes"] = 1
    else:
        Path(spec["operator_secret"]).write_bytes(turn.key.read_bytes())
        with pytest.raises(operations.OperationFailed) as caught:
            turn()
        assert "independent" in str(caught.value.__cause__)
        return
    with pytest.raises(ValueError):
        turn("plan")


@pytest.mark.parametrize("limit,budget", [("max_rows", 1), ("max_bytes", 13)])
def test_restore_reserves_the_whole_cold_barrier_before_import(
    restoring, monkeypatch, limit, budget
):
    turn = restoring
    turn.plan["limits"][limit] = budget
    for member in turn.members:
        member["limits"][limit] = budget

    def unexpected(*args, **kwargs):
        pytest.fail("insufficient whole-cohort budget before archive scan")

    monkeypatch.setattr(restore.drills, "recovery_cli", unexpected)
    for action in ("plan", "advance"):
        with pytest.raises(ValueError, match="fleet"):
            turn(action)
    assert not list(turn.state.iterdir()) and not turn.worker.attempts
    assert all(not list(p.parent.glob(".antfly-restore-*")) for p in turn.targets)


@pytest.mark.parametrize("fault", ["expansion", "growth", "none"])
def test_restore_aggregate_cap_follows_expansion_and_closed_files(
    restoring, monkeypatch, fault
):
    turn = restoring
    budget = 47 if fault == "expansion" else 48
    turn.plan["limits"].update(max_rows=2, max_bytes=budget)
    for member in turn.members:
        member["limits"].update(max_rows=2, max_bytes=budget)
    caps = []

    def verify(*args):
        caps.append(args[args.index("--max-expanded-bytes") + 1])
        return SimpleNamespace(stdout=json.dumps(turn.worker.header), returncode=0)

    monkeypatch.setattr(
        restore.drills, "recovery_cli", lambda *_, report_memory_bytes: verify
    )
    if fault == "expansion":
        with pytest.raises(operations.OperationFailed) as caught:
            turn()
        assert caught.value.report["phase"] == "validate"
        assert caps == [40, 23] and not turn.worker.attempts
        return
    advance_to(turn, "execute")
    assert caps == [41, 24]
    if fault == "growth":
        worker = restore.native_report

        def larger(command, *args, **kwargs):
            report = worker(command, *args, **kwargs)
            (turn.worker.attempts[-1] / "database/wal").write_bytes(b"x" * 19)
            return report

        monkeypatch.setattr(restore, "native_report", larger)
        with pytest.raises(operations.OperationFailed):
            turn()
        assert len(turn.worker.attempts) == 1
        assert not any(p.exists() for p in turn.targets)
        assert turn("cancel")["phase"] == "cancel"
        receipts = turn("cancel")["evidence"]["cancel"]["receipts"]
        assert receipts[turn.keys[0]]["private_staging_retained"]
        assert not receipts[turn.keys[1]]["private_staging_retained"]
    else:
        done = advance_to(turn, "complete")
        assert done["progress"]["bytes"] == 24
        proofs = done["evidence"]["verify"]["receipts"]
        assert sum(p["verified_probes"] for p in proofs.values()) == 2


def test_restore_preflights_probe_counts_from_each_pinned_document(
    restoring, monkeypatch
):
    turn = restoring
    turn.plan["limits"]["max_rows"] = 2
    for member in turn.members:
        member["limits"]["max_rows"] = 2
    spec = turn.members[1]["spec"]
    checks = Path(spec["checks"])
    doc = json.loads(checks.read_bytes())
    doc["probes"].append(dict(doc["probes"][0], key="second"))
    checks.write_text(json.dumps(doc))
    spec["checks_sha256"] = restore_cases._sha(checks)
    monkeypatch.setattr(
        restore.drills, "recovery_cli", lambda *_: pytest.fail("late probe check")
    )
    with pytest.raises(operations.OperationFailed) as caught:
        turn()
    assert "fleet row budget" in str(caught.value.__cause__)
    assert not turn.worker.attempts


def test_parallel_cold_restore_uses_both_workers_before_either_publication(
    restoring, monkeypatch
):
    turn = restoring
    turn.plan["limits"].update(memory_bytes=128 << 20, concurrency=2)
    advance_to(turn, "verify")
    verify = restore.native_report
    ready = Barrier(2, timeout=5)
    readers = set()

    def read(*args, **kwargs):
        readers.add(get_ident())
        ready.wait()
        assert not any(path.exists() for path in turn.targets)
        return verify(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(restore, "native_report", read)
        receipt = turn()
    assert len(readers) == 2 and receipt["phase"] == "publish"
    assert not any(path.exists() for path in turn.targets)
    assert turn()["phase"] == "publish"
    assert [path.exists() for path in turn.targets] == [True, False]


def test_restore_cold_workers_spend_the_same_deadline(restoring, monkeypatch):
    turn = restoring
    advance_to(turn, "verify")
    worker = restore.native_report
    clock = [time.monotonic()]
    timeouts = []

    def read(command, timeout, **kwargs):
        timeouts.append(timeout)
        proof = worker(command, timeout, **kwargs)
        clock[0] += 6
        return proof

    turn.timeout = 10
    with monkeypatch.context() as patch:
        patch.setattr(time, "monotonic", lambda: clock[0])
        patch.setattr(restore, "native_report", read)
        with pytest.raises(operations.OperationFailed) as caught:
            turn("advance", "--max-turns", "3")
    assert timeouts == pytest.approx([10, 4])
    assert caught.value.report["phase"] == "verify"
    assert caught.value.report["error"] == "deadline"
    assert not any(path.exists() for path in turn.targets)
    assert turn()["phase"] == "publish"


def test_restore_prepare_pause_retry_and_cancel_without_sources(restoring, monkeypatch):
    turn = restoring
    assert turn("plan")["plan"]["estimated"]["archive_bytes"] == 14
    assert turn()["phase"] == "prepare"
    turn.lose(monkeypatch, "prepared")
    home = turn.targets[0].parent
    (unknown,) = home.glob(".antfly-restore-*")
    assert turn("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        turn()
    turn("resume")
    assert turn()["phase"] == "prepare"
    assert len(list(home.glob(".antfly-restore-*"))) == 2
    Path(turn.members[0]["spec"]["operator_secret"]).unlink()
    for plan in turn.members:
        Path(plan["spec"]["archive"]).unlink()
    assert turn("cancel")["phase"] == "cancel"
    final = turn("cancel")
    assert final["phase"] == "cancelled"
    proofs = final["evidence"]["cancel"]["receipts"]
    assert proofs[turn.keys[0]]["unclaimed_staging_present"]
    assert not proofs[turn.keys[1]]["unclaimed_staging_present"]
    assert list(home.glob(".antfly-restore-*")) == [unknown]
    assert not any(p.exists() for p in turn.targets)
    assert not turn.worker.attempts


@pytest.mark.parametrize("fault", ["reappeared", "removed", "replaced", "late"])
def test_cancel_rechecks_each_restore_stage_before_completion(
    restoring, monkeypatch, fault
):
    turn = restoring
    advance_to(turn, "execute")
    first, second = [next(t.parent.glob(".antfly-restore-*")) for t in turn.targets]
    retained = fault in ("removed", "replaced")
    if retained:
        turn()  # A completed import leaves a nonempty stage to inventory.
    assert turn("cancel")["phase"] == "cancel"
    assert first.exists() is retained
    parked = first.parent / "parked"
    if retained:
        first.rename(parked)

    def foreign():
        first.mkdir(mode=0o700)
        (first / "unowned").write_bytes(b"foreign")

    scan = restore.RestoreAdapter.has_unclaimed_stage

    def late(member, ctx, state, identity):
        if ctx.operation_id == turn.keys[1]:
            foreign()
        return scan(member, ctx, state, identity)

    with monkeypatch.context() as m:
        if fault == "late":
            m.setattr(restore.RestoreAdapter, "has_unclaimed_stage", late)
        elif fault != "removed":
            foreign()
        with pytest.raises(operations.OperationFailed) as caught:
            turn("cancel")
        assert "restore" in str(caught.value.__cause__)
        # A changed prior receipt blocks further cleanup. A late change
        # during the last scan must still block publication of the receipt.
        assert second.exists() is (fault != "late")
    if fault != "removed":
        assert (first / "unowned").read_bytes() == b"foreign"
        first.rename(first.parent / "quarantine")
    if retained:
        parked.rename(first)
    final = turn("cancel")
    assert final["phase"] == "cancelled"
    proof = final["evidence"]["cancel"]["receipts"][turn.keys[0]]
    assert proof["private_staging_retained"] is retained
    assert not proof["unclaimed_staging_present"]
    assert not any(p.exists() for p in turn.targets)


@pytest.mark.parametrize("final", [True, False])
def test_fleet_restore_cancel_rechecks_staging_at_receipt_sync(
    restoring, monkeypatch, final
):
    turn = restoring
    advance_to(turn, "execute")
    first, second = [next(t.parent.glob(".antfly-restore-*")) for t in turn.targets]
    if final:
        assert turn("cancel")["phase"] == "cancel"
    sibling = first.parent / f".antfly-restore-{turn.keys[0]}-unknown"

    def late():
        # A fresh cancellation also syncs its initial intent before cleanup.
        if not first.exists():
            changed = sibling if final else first
            changed.mkdir(mode=0o700)
            (changed / "unowned").write_bytes(b"foreign")

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "cancelled" if final else "cancel", late)
        with pytest.raises(operations.OperationFailed) as failure:
            turn("cancel")
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == "cancel" and pending["claimed"]
    assert "cancel" not in pending["evidence"]
    if not final:
        assert second.is_dir()
        first.rename(sibling)
        assert turn("cancel")["phase"] == "cancel"
    result = turn("cancel")
    assert result["phase"] == "cancelled"
    proof = result["evidence"]["cancel"]["receipts"][turn.keys[0]]
    assert not proof["private_staging_retained"]
    assert proof["unclaimed_staging_present"]
    assert (sibling / "unowned").read_bytes() == b"foreign"
    assert not any(target.exists() for target in turn.targets)


def test_restore_import_and_cleanup_lose_independent_replies(restoring, monkeypatch):
    turn = restoring
    first, second = turn.targets
    advance_to(turn, "execute")
    turn.lose(monkeypatch, "bytes")
    interrupted = turn.worker.attempts[0]
    assert turn()["progress"]["bytes"] == 12
    assert turn.worker.attempts[1] != interrupted
    assert turn()["progress"]["bytes"] == 24
    assert turn()["phase"] == "publish"
    assert not first.exists() and not second.exists()
    turn.lose(monkeypatch, "published")
    inode = first.stat().st_ino
    assert not second.exists()
    with pytest.raises(ValueError, match="authorized"):
        turn("cancel")
    assert turn()["phase"] == "publish"
    assert first.stat().st_ino == inode and not second.exists()
    assert turn()["phase"] == "retire"
    assert second.is_dir()
    turn.lose(monkeypatch, "retired")
    assert turn()["phase"] == "retire"
    final = turn()
    assert final["phase"] == "complete"
    receipts = final["evidence"]["retire"]["receipts"]
    assert receipts[turn.keys[0]]["private_staging_retained"]
    assert not receipts[turn.keys[0]]["unclaimed_staging_present"]
    assert not receipts[turn.keys[1]]["private_staging_retained"]
    assert all(not r["source_retired"] for r in receipts.values())
    assert (interrupted / "database/wal").read_bytes() == b"active"
    assert all(
        Path(m["spec"]["archive"]).read_bytes() == b"archive" for m in turn.members
    )


def test_restore_requires_every_source_and_candidate_before_rename(restoring):
    turn = restoring
    advance_to(turn, "execute")
    assert turn()["phase"] == "execute"
    source = Path(turn.members[1]["spec"]["archive"])
    source.write_bytes(b"changed")
    with pytest.raises(operations.OperationFailed):
        turn()
    assert not any(p.exists() for p in turn.targets)
    assert turn("cancel")["phase"] == "cancel"
    cancelled = turn("cancel")
    assert cancelled["evidence"]["cancel"]["receipts"][turn.keys[0]][
        "private_staging_retained"
    ]


@pytest.mark.parametrize(
    "phase,receipt,changed",
    [
        ("validate", "prepare", "destination"),
        ("prepare", "prepare", "destination"),
        ("execute", "execute", "destination"),
        ("execute", "execute", "staged-wal"),
    ],
)
def test_restore_fleet_checks_unpublished_member_before_accepting_progress(
    restoring, monkeypatch, phase, receipt, changed
):
    turn = restoring
    if phase != "validate":
        advance_to(turn, phase)
    target = turn.targets[1 if phase == "validate" else 0]
    sibling = target.with_name(target.name + restore._CLEANUP_SUFFIX)

    def change():
        if changed == "destination":
            sibling.mkdir()
        else:
            wal = turn.worker.attempts[-1] / "database/wal"
            assert wal.read_bytes() == b"active"
            wal.write_bytes(b"edited")

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, change)
        with pytest.raises(operations.OperationFailed) as failure:
            turn()
    pending = turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == phase and pending["claimed"]
    assert not any(p.exists() for p in turn.targets)
    if changed == "destination":
        sibling.rmdir()
    assert turn()["phase"] == receipt
    if changed == "staged-wal":
        # Retry in a fresh attempt. Never certify the interrupted worker's WAL.
        assert len(turn.worker.attempts) == 2
        assert (turn.worker.attempts[0] / "database/wal").read_bytes() == b"edited"
        assert (turn.worker.attempts[1] / "database/wal").read_bytes() == b"active"


@pytest.mark.parametrize(
    "phase,receipt,changed",
    [
        ("verify", "publish", "stage"),
        ("verify", "publish", "grant"),
        ("publish", "publish", "stage"),
        ("publish", "publish", "installed"),
        ("retire", "retire", "installed"),
    ],
)
def test_fleet_restore_revalidates_closed_roots_during_receipt_sync(
    restoring, monkeypatch, phase, receipt, changed
):
    turn = restoring
    advance_to(turn, phase)
    first, second = turn.targets
    if changed == "grant":
        path = second.parent / "grant"
    elif changed == "stage":
        path = turn.worker.attempts[1] / "database/wal"
    else:
        path = (second if phase == "retire" else first) / "wal"
    events = []

    def change():
        assert path.is_file()
        events.append(path.read_bytes())
        path.write_bytes(b"changed")

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, change)
        with pytest.raises(operations.OperationFailed):
            turn()
    assert len(events) == 1
    pending = turn("status")
    assert pending["phase"] == phase and pending["claimed"]
    assert phase not in pending["evidence"]
    assert first.exists() == (phase != "verify")
    assert second.exists() == (phase == "retire")
    if changed == "grant":
        # A fresh turn may verify under a renewed grant. It cannot import
        # the earlier cold proof from the interrupted turn.
        path.write_bytes(events[0])
        assert turn()["phase"] == "publish"
        assert not first.exists() and not second.exists()
        return
    # Leave installed data where it is. A retry has to authenticate the
    # changed copy before advancing a sibling or accepting cleanup.
    with pytest.raises(operations.OperationFailed):
        turn()
    assert second.exists() == (phase == "retire")


@pytest.mark.parametrize(
    "fault", ["pending", "published", "retiring", "grant", "during_read"]
)
def test_restore_fleet_never_advances_past_sibling_drift(restoring, monkeypatch, fault):
    turn = restoring
    first, second = turn.targets
    advance_to(turn, "publish")
    if fault == "pending":
        (turn.worker.attempts[1] / "database/wal").write_bytes(b"changed")
    elif fault in ("grant", "during_read"):
        worker = restore.native_report

        def revoke(command, *args, **kwargs):
            report = worker(command, *args, **kwargs)
            if Path(command[3]) == turn.worker.attempts[0] / "database":
                if fault == "grant":
                    (second.parent / "grant").write_text("changed")
                else:
                    (turn.worker.attempts[1] / "database/wal").write_bytes(b"rewrit")
            return report

        monkeypatch.setattr(restore, "native_report", revoke)
    elif fault == "published":
        assert turn()["phase"] == "publish"
        (first / "wal").write_bytes(b"changed")
    else:
        advance_to(turn, "retire")
        (second / "wal").write_bytes(b"changed")
    with pytest.raises(operations.OperationFailed):
        turn()
    assert first.exists() == (fault in ("published", "retiring"))
    assert second.exists() == (fault == "retiring")
    if fault == "retiring":
        assert turn.worker.attempts[0].is_dir()


@pytest.mark.skipif(
    not (os.getenv("ANTFLY_LIBRARY") and os.getenv("ANTFLY_CLI")),
    reason="requires an existing SDK library and packaged CLI",
)
def test_real_restore_cohort_lost_publication_and_grant_renewal(tmp_path, monkeypatch):
    members = []
    for name in ("a", "b"):
        parent = tmp_path / name
        parent.mkdir(mode=0o700)
        spec, grants, secret = restore_cases.native_restore_fixture(parent, monkeypatch)
        members.append(_plan("restore", spec, 2))
    from test_protected_tables import _proof

    run = Fleet(tmp_path, None, members)
    # Each member uses one document and one relational probe. The cold
    # barrier authenticates all four in one turn under the parent deadline.
    run.plan["limits"].update(max_rows=4, memory_bytes=128 << 20, concurrency=2)
    first, second = [Path(m["spec"]["destination"]) for m in members]
    verified = advance_to(run, "publish")
    for receipt in verified["evidence"]["verify"]["receipts"].values():
        assert receipt["verified_tables"] == receipt["verified_probes"] == 2
    assert not first.exists() and not second.exists()
    run.lose(monkeypatch, "published")
    inode = first.stat().st_ino
    grant = second.parent / "reports.decrypt"
    policy, roles, relational = grants["reports"]
    grant.write_bytes(
        _proof(secret, policy, roles[1:2], "write", relational=relational)
    )
    with pytest.raises(operations.OperationFailed):
        run()
    assert first.stat().st_ino == inode and not second.exists()
    grant.write_bytes(_proof(secret, policy, roles[::2], "read", relational=relational))
    done = advance_to(run, "complete")
    assert first.stat().st_ino == inode
    for member in members:
        spec = member["spec"]
        receipt = done["evidence"]["retire"]["receipts"][member["operation_id"]]
        assert receipt["published"] and not receipt["private_staging_retained"]
        assert not receipt["source_retired"]
        assert (Path(spec["destination"]) / "directory.key").is_file()
        assert restore_cases._sha(Path(spec["archive"])) == spec["archive_sha256"]
