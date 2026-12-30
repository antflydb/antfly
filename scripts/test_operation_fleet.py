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
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation as cli
import test_operation_restore as restore_cases
from recovery import lifecycle, managed, operation_restore as restore, operations
from recovery.operation_fleet import MAX_MEMBERS
from recovery.operation_managed import Migration
from recovery.operations import Step
from test_managed_lifecycle import managed_operation_fixture, rewrap_plan, rotation
from test_operation_managed import LostReply, advance_to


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
                assert ctx.retry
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
    assert [fleet()["progress"]["rows"] for _ in range(4)] == [2, 3, 5, 6]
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
        advance_to(turn, "publish")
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


def test_retirement_reconciles_each_missing_generation(tmp_path, monkeypatch):
    """Exercise the real historical adapter without the native library."""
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

        def reclaim(suffix, *, envelope_sha256, operator_secret):
            assert (
                suffix is None
                and envelope == envelope_sha256
                and operator_secret == secret
            )
            existed = old.exists()
            old.unlink(missing_ok=True)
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
            verify_retired_file=lambda *a, **kw: old.read_bytes(),
            reclaim_retired_file=reclaim,
        )
        check_current()
        yield SimpleNamespace(protected_table=lambda name: table)
        store_pin.confirm_active_close()
        check_current()

    monkeypatch.setattr(lifecycle, "open_offline", opened)
    recovery = Fleet(
        tmp_path,
        stores,
        [dict(p, operation="recover", table="reports") for p in sources],
    )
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
