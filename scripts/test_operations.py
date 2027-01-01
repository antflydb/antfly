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

"""Fault-injected contract for the durable maintenance cursor."""

import json
import os
import signal
import stat
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from functools import partial

import pytest

from recovery import operations as ops


def test_streamed_plan_needs_eof_before_the_deadline():
    import encryption_operation as cli
    from recovery.evidence import RecoveryDeadlineExceeded

    reader, writer = os.pipe()
    try:
        os.write(writer, b"{}")
        with pytest.raises(RecoveryDeadlineExceeded):
            cli._streamed_plan(reader, time.monotonic() + 0.02)
    finally:
        os.close(reader)
        os.close(writer)


def test_waiting_for_streamed_plan_observes_a_stop_request(monkeypatch):
    import encryption_operation as cli
    from recovery import operation_control

    previous = signal.getsignal(signal.SIGTERM)

    class Poll:
        def register(self, *args):
            pass

        def poll(self, timeout):
            assert 0 < timeout <= 250
            assert signal.getsignal(signal.SIGTERM) != previous
            signal.raise_signal(signal.SIGTERM)
            return []

    monkeypatch.setattr(operation_control.select, "poll", Poll)
    with cli._interrupt_checks() as check, pytest.raises(InterruptedError):
        cli._streamed_plan(-1, time.monotonic() + 60, check)
    assert signal.getsignal(signal.SIGTERM) == previous


def after_receipt_sync(patch, phase, callback, *, dispatch=False):
    """Inject a change after the receipt file is durable, before replacement."""
    persist = ops.publish_checkpoint_bytes

    def save(directory, path, expected, **options):
        state = json.loads(expected)["state"]
        target = ops._DISPATCH in state["data"] if dispatch else not state["claimed"]
        if state["phase"] == phase and target:
            check = options["replace_if"]

            def before_replace():
                callback()
                check()

            options["replace_if"] = before_replace
        return persist(directory, path, expected, **options)

    patch.setattr(ops, "publish_checkpoint_bytes", save)


class Crash(BaseException):
    pass


class Owner:
    def __init__(self):
        self.term = 1
        self.serving = True
        self.started = []
        self.committed = set()
        self.publication = {"verified": True}
        self.interrupt = None
        self.block = False

    def describe(self):
        return dict(
            scope="table:orders",
            dependencies=["disk:2"],
            estimated={"rows": 3},
            prerequisites=["cold recovery"],
        )

    @contextmanager
    def admit(self, ctx, data):
        term = self.term

        class Guard:
            def check(_self):
                if not self.serving or self.term != term:
                    raise BlockingIOError()

        yield Guard()

    def _step(self, ctx, data):
        self.started.append((ctx.phase, ctx.retry))
        ctx.check()
        receipt = (ctx.phase, data.get("rows", 0), data.get("stopped_verified"))
        self.committed.add(receipt)
        if ctx.phase == self.interrupt:
            self.interrupt = None
            raise Crash()
        if self.block:
            self.term += 1
            ctx.check()
        if ctx.phase == "execute":
            count = min(data.get("rows", 0) + ctx.max_rows, 3)
            return ops.Step(
                dict(data, rows=count, source_path="private"), done=count == 3
            )
        if ctx.phase == "publish":
            assert ctx.evidence["verify"] == {"verified": True}
            return ops.Step(data, evidence=self.publication)
        if ctx.phase == "retire":
            assert ctx.evidence["publish"] == self.publication
            if self.publication.get("requires_stopped_recovery") and not data.get(
                "stopped_verified"
            ):
                return ops.Step(dict(data, stopped_verified=True), done=False)
        evidence = (
            {"verified": True} if ctx.phase in ("verify", "retire", "cancel") else None
        )
        return ops.Step(data, evidence=evidence)

    validate = prepare = execute = verify = publish = retire = cancel = _step


@pytest.fixture
def case(tmp_path):
    tmp_path.chmod(0o700)
    owner = Owner()
    plan = dict(
        version=1,
        operation_id="b" * 32,
        operation="migrate",
        backend="local",
        spec={"object": "orders"},
        limits=dict(
            max_rows=2, memory_bytes=64 << 20, max_bytes=512 << 20, concurrency=1
        ),
    )
    pin = tmp_path / (plan["operation_id"] + ".json")
    return (
        owner,
        plan,
        pin,
        partial(ops.run, plan, pin, operator_secret=os.urandom(32), adapter=owner),
    )


@pytest.fixture
def cli_turn(case, monkeypatch, capsys, request):
    import encryption_operation as cli

    owner, plan, pin, turn = case
    route = getattr(request, "param", (plan["backend"], plan["operation"], ""))
    plan["backend"], plan["operation"], scope = route
    if scope:
        plan["spec"]["scope"] = scope
    capability = replace(cli.ROUTES[route], factory=lambda *_: owner)
    if capability.cold_rejoin:
        owner.publication["requires_cold_rejoin"] = True
        if plan["operation"] == "rotate":
            owner.publication["requires_stopped_recovery"] = True
    monkeypatch.setitem(cli.ROUTES, route, capability)
    path = pin.parent / "plan.json"
    path.write_text(json.dumps(plan))
    key = pin.parent / "controller.key"
    key.write_bytes(turn.keywords["operator_secret"])
    key.chmod(0o600)

    def invoke(action, *options, code=0):
        args = [
            action,
            "--plan",
            str(path),
            "--state-dir",
            str(pin.parent),
            "--controller-secret-file",
            str(key),
            *options,
        ]
        saved = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
        try:
            assert cli.main(args) == code
        finally:
            assert all(signal.getsignal(s) == h for s, h in saved.items())
        output = capsys.readouterr()
        assert not output.err
        assert str(pin.parent) not in output.out and "private" not in output.out
        return json.loads(output.out)

    return invoke


def _registered_routes(*, rejoin_only=False):
    import encryption_operation as cli

    return [
        pytest.param(key, id="-".join(filter(None, key)))
        for key in sorted(cli.ROUTES)
        if not rejoin_only or cli.ROUTES[key].cold_rejoin
    ]


@pytest.mark.parametrize("cli_turn", _registered_routes(), indirect=True)
def test_registered_route_reacquires_budget_and_authority_at_every_turn(
    case, cli_turn, monkeypatch
):
    """Exercise CLI dispatch and real journals with a deterministic adapter."""
    from recovery import operation_control

    owner, plan, pin, _ = case
    admissions = []
    admit = owner.admit

    @contextmanager
    def observed(ctx, data):
        budget = operation_control.current()
        assert ctx.operation_id == plan["operation_id"]
        assert ctx.deadline == budget.deadline
        for field, expected in plan["limits"].items():
            assert getattr(ctx, field) == getattr(budget, field) == expected
        admissions.append((ctx.phase, ctx.retry, owner.term, ctx.deadline))
        with admit(ctx, data) as guard:
            yield guard

    monkeypatch.setattr(owner, "admit", observed)
    preview = cli_turn("plan")
    assert not pin.exists() and not admissions
    owner.interrupt = "execute"
    with pytest.raises(Crash):
        cli_turn(
            "advance", "--max-turns", "3", "--if-match", preview["checkpoint_sha256"]
        )
    assert operation_control.current() is None
    assert [phase for phase, *_ in admissions] == ["validate", "prepare", "execute"]
    assert len({info[-1] for info in admissions}) == 1
    current = cli_turn("status")
    assert current["phase"] == "execute" and current["claimed"]
    assert cli_turn("pause", "--if-match", current["checkpoint_sha256"])["paused"]
    owner.term += 1
    resumed = cli_turn("resume")
    assert len(admissions) == 3
    result = cli_turn(
        "advance", "--max-turns", "6", "--if-match", resumed["checkpoint_sha256"]
    )
    assert admissions[3][:3] == ("execute", True, owner.term)
    assert len({info[-1] for info in admissions[3:]}) == 1
    assert admissions[3][-1] > admissions[0][-1]
    if plan["operation"] == "retire":
        assert result["wait_for"] == "retirement_approval"
        assert admissions[-1][0] == "publish"
        result = cli_turn(
            "advance", "--retirement-approval", result["required_approval"]
        )
    stopped = owner.publication.get("requires_stopped_recovery", False)
    if stopped:
        assert result["wait_for"] == "stopped_recovery"
        result = cli_turn("advance", "--max-turns", "6")
    if owner.publication.get("requires_cold_rejoin"):
        assert result["wait_for"] == "cold_rejoin"
        result = cli_turn("advance")
    assert result["finished"] and result["phase"] == "complete"
    assert result["turns"] == len(owner.committed) == 7 + int(stopped)
    assert [row[:2] for row in admissions] == owner.started
    assert cli_turn("status") == result
    assert operation_control.current() is None


@pytest.mark.parametrize(
    "cli_turn", _registered_routes(rejoin_only=True), indirect=True
)
def test_registered_route_requires_recovery_on_publication_and_replay(case, cli_turn):
    owner, plan, pin, turn = case
    required = (
        "requires_stopped_recovery"
        if plan["operation"] == "rotate"
        else "requires_cold_rejoin"
    )
    del owner.publication[required]
    rejected = cli_turn("advance", "--max-turns", "10", code=1)
    assert rejected["phase"] == "publish" and rejected["error"] == "rejected"
    assert rejected["claimed"] and "publish" not in rejected["evidence"]
    owner.publication[required] = True
    assert cli_turn("advance", "--max-turns", "10")["phase"] == "retire"
    assert owner.started[-1] == ("publish", True)

    # Even an authenticated checkpoint must satisfy the registered contract
    # before controls replay it or a new admission can run.
    state = json.loads(pin.read_bytes())["state"]
    del state["evidence"]["publish"][required]
    raw, _ = ops._checkpoint_bytes(state, turn.keywords["operator_secret"])
    pin.write_bytes(raw)
    owner.serving = False
    for action in ("status", "pause", "advance"):
        assert cli_turn(action, code=1) == {
            "version": 1,
            "finished": False,
            "error": "rejected",
        }
    assert pin.read_bytes() == raw


@pytest.mark.parametrize("cli_turn", _registered_routes(), indirect=True)
def test_registered_route_cancellation_replays_the_verified_receipt(case, cli_turn):
    owner, _, _, _ = case
    started = cli_turn("advance", "--max-turns", "2")
    assert started["phase"] == "execute"
    owner.interrupt = "cancel"
    with pytest.raises(Crash):
        cli_turn("cancel", "--if-match", started["checkpoint_sha256"])
    saved = cli_turn("status")
    assert saved["phase"] == "cancel" and saved["claimed"]
    owner.term += 1
    cancelled = cli_turn("cancel", "--if-match", saved["checkpoint_sha256"])
    assert cancelled["phase"] == "cancelled" and cancelled["finished"]
    assert cli_turn("cancel") == cancelled
    assert owner.started == [
        ("validate", False),
        ("prepare", False),
        ("cancel", False),
        ("cancel", True),
    ]


def test_cli_redacts_argument_and_setup_failures(cli_turn, case):
    owner, _, pin, _ = case
    rejected = {"version": 1, "error": "rejected", "finished": False}
    assert cli_turn("private-action", code=1) == rejected
    assert cli_turn("advance", "--max-turns", "private", code=1) == rejected

    def fail():
        raise RuntimeError("private provider diagnostic")

    owner.describe = fail
    assert cli_turn("advance", code=1) == dict(rejected, error="adapter")
    assert not pin.exists()


def test_cli_inherits_parent_budget_through_output(cli_turn, case, monkeypatch):
    from recovery import operation_control

    _, plan, _, _ = case
    encode = operation_control.encode_report
    seen = []

    def collect(report):
        seen.append(operation_control.current())
        return encode(report)

    monkeypatch.setattr(operation_control, "encode_report", collect)
    with operation_control.admitted(time.monotonic() + 5, plan["limits"]) as parent:
        assert cli_turn("advance", "--max-turns", "2")["turns"] == 2
        assert seen == [parent]
        assert operation_control.current() is parent


def test_cli_rejects_plan_over_declared_memory_before_authority(cli_turn, case):
    _, plan, pin, _ = case
    plan["limits"]["memory_bytes"] = 4 << 20
    plan["spec"]["object"] = "x" * (1 << 18)
    (pin.parent / "plan.json").write_text(json.dumps(plan))
    assert cli_turn("advance", code=1)["error"] == "rejected"
    assert not pin.exists()


@pytest.mark.parametrize(
    "name", ["managed_lifecycle", "managed_fleet", "rewrap_stopped_voter"]
)
def test_offline_reports_bounded_before_release(monkeypatch, name):
    import importlib
    from recovery import operation_control

    command = importlib.import_module(name)
    requests = {
        "managed_lifecycle": "--directory d --options o --operator-secret-file k pending-migrations",
        "managed_fleet": "--plan p --state-dir d --operator-secret-file k",
        "rewrap_stopped_voter": "--root d --backend raft --root-id 1 --group 1 --current k --successor s",
    }
    argv = ["--memory-bytes", str(4 << 20), *requests[name].split()]
    monkeypatch.setattr(command, "_run", lambda *_: {"status": "ok"})
    assert command.run(argv) == json.loads(command.run(argv, encoded=True))
    monkeypatch.setattr(command, "_run", lambda *_: {"receipt": "x" * (1 << 19)})
    with pytest.raises(operation_control.ReportTooLarge):
        command.run(argv, encoded=True)
    assert operation_control.current() is None


@pytest.mark.parametrize("invalid", [{"backend": []}, {"spec": []}, {"limits": {}}])
def test_invalid_plan_rejected_before_adapter_or_checkpoint(case, invalid):
    _, plan, pin, turn = case
    with pytest.raises(ValueError, match="invalid maintenance"):
        ops.run(
            dict(plan, **invalid),
            pin,
            operator_secret=turn.keywords["operator_secret"],
            adapter_factory=lambda: pytest.fail("loaded provider for an invalid plan"),
        )
    assert not pin.exists()


def test_cli_restores_handlers_and_preserves_unhandled_crash(cli_turn, case):
    owner, _, _, _ = case
    owner.interrupt = "validate"
    with pytest.raises(Crash):
        cli_turn("advance")
    saved = cli_turn("status")
    assert saved["claimed"] and saved["error"] is None
    assert cli_turn("advance")["turns"] == 1
    assert owner.started == [("validate", False), ("validate", True)]


@pytest.mark.parametrize("signum", (signal.SIGINT, signal.SIGTERM))
def test_cli_interrupt_during_publication_reconciles_one_writer(cli_turn, case, signum):
    owner, _, pin, _ = case
    ready = cli_turn("advance", "--max-turns", "5")
    assert ready["phase"] == "publish"
    written = []
    previous = signal.getsignal(signum)

    def publish(ctx, data):
        if not ctx.dispatched():
            assert not ctx.retry
            ctx.before_dispatch()
            assert signal.getsignal(signum) != previous
            signal.raise_signal(signum)
            # No asynchronous exception may split this simulated mutation.
            written.append(ctx.operation_id)
        else:
            assert ctx.retry and written == [ctx.operation_id]
        return ops.Step(data, evidence={"published": True})

    owner.publish = publish
    failed = cli_turn("advance", "--max-turns", "5", code=1)
    assert failed["error"] == "interrupted" and failed["claimed"]
    assert failed["turns"] == ready["turns"] and failed["phase"] == "publish"
    assert failed["progress_sha256"] == ready["progress_sha256"]
    assert failed["evidence"] == ready["evidence"]
    assert ops._DISPATCH in json.loads(pin.read_bytes())["state"]["data"]
    assert cli_turn("cancel", code=1)["error"] == "rejected"
    assert cli_turn("status") == failed
    recovered = cli_turn("advance", "--if-match", failed["checkpoint_sha256"])
    assert recovered["phase"] == "retire" and not recovered["claimed"]
    assert recovered["evidence"]["publish"] == {"published": True}
    assert written == [ready["plan"]["operation_id"]]


def test_interrupt_after_claim_sync_reports_only_the_adopted_attempt(
    case, cli_turn, monkeypatch
):
    owner, _, pin, _ = case
    persist = ops.publish_checkpoint_bytes
    previous = signal.getsignal(signal.SIGINT)

    def save(directory, path, expected, **options):
        state = json.loads(expected)["state"]
        if state["claimed"] and not state["error"]:
            assert signal.getsignal(signal.SIGINT) != previous
            if state["attempts"] == 1:
                generation = persist(directory, path, expected, **options)
                signal.raise_signal(signal.SIGINT)
                return generation
            signal.raise_signal(signal.SIGINT)
        return persist(directory, path, expected, **options)

    with monkeypatch.context() as patch:
        patch.setattr(ops, "publish_checkpoint_bytes", save)
        failed = cli_turn("advance", code=1)
        assert failed["error"] == "interrupted" and failed["claimed"]
        assert failed["attempts"] == 1 and failed["turns"] == 0
        before = pin.read_bytes()
        # The second attempt ended before replacement. It cannot claim
        # the previous failure as its own or advance the journal.
        assert cli_turn("advance", code=1) == {
            "version": 1,
            "error": "interrupted",
            "finished": False,
        }
        assert pin.read_bytes() == before and not owner.started
    assert cli_turn("status") == failed
    assert cli_turn("advance")["phase"] == "prepare"
    assert owner.started == [("validate", True)]


@pytest.mark.parametrize("phase", ops.PHASES[1:])
@pytest.mark.parametrize("backend", ops.BACKENDS)
def test_crash_during_committed_turn(case, backend, phase):
    owner, plan, pin, turn = case
    plan["backend"] = backend
    owner.interrupt = phase
    with pytest.raises(Crash):
        for _ in range(10):
            turn()
    cursor = turn(action="status")
    assert cursor["phase"] == phase and cursor["claimed"]
    if phase in ("publish", "retire"):
        with pytest.raises(ValueError, match="authorized"):
            turn(action="cancel")
    owner.term += 1
    result = turn()
    assert owner.started[-1] == (phase, True)
    for _ in range(9):
        if result["finished"]:
            break
        result = turn()
    assert result["phase"] == "complete" and not result["claimed"]
    assert (
        len(owner.committed) == 7 and result["attempts"] == 8 and result["turns"] == 7
    )
    assert result["progress"] == {"rows": 3} and "private" not in json.dumps(result)
    assert turn() == result
    assert set(result["evidence"]) == {"verify", "publish", "retire"}
    assert pin.stat().st_mode & 0o077 == 0


@pytest.mark.parametrize("phase", ("plan", "prepare", "execute", "verify", "publish"))
def test_control_at_safe_boundaries(case, phase):
    owner, plan, pin, turn = case
    preview = turn(action="plan")
    assert not pin.exists()
    observed = preview
    while observed["phase"] != phase:
        observed = turn()
    stop = turn(action="pause", expected=observed["checkpoint_sha256"])
    assert stop["paused"] and turn(action="pause") == stop
    assert stop["wait_for"] == "resume"
    with pytest.raises(ValueError, match="paused"):
        turn()
    with pytest.raises(ValueError, match="preview"):
        turn(action="resume", expected=preview["checkpoint_sha256"])
    assert not turn(action="resume")["paused"]
    cancelled = turn(action="cancel")
    assert cancelled["phase"] == "cancelled" and turn(action="cancel") == cancelled
    assert "publish" not in {phase for phase, _ in owner.started}


def test_local_writer_intent_is_private_and_bound_to_the_cut(case):
    owner, plan, pin, turn = case
    while (before := turn())["phase"] != "publish":
        pass
    original = owner.publish

    def publish(ctx, data):
        assert ops._DISPATCH not in data
        if not ctx.retry:
            raise ops.ObservationUnavailable()
        if not ctx.dispatched():
            ctx.before_dispatch()
            raise Crash
        return original(ctx, data)

    owner.publish = publish
    with pytest.raises(ops.OperationFailed) as unavailable:
        turn()
    assert unavailable.value.report["claimed"]
    assert ops._DISPATCH not in json.loads(pin.read_bytes())["state"]["data"]
    with pytest.raises(Crash):
        turn()
    checkpoint = pin.read_bytes()
    state = json.loads(checkpoint)["state"]
    assert state["data"][ops._DISPATCH]["member"] == plan["operation_id"]
    public = turn(action="status")
    assert public["plan"] == before["plan"]
    assert public["progress_sha256"] == before["progress_sha256"]
    assert public["checkpoint_sha256"] != before["checkpoint_sha256"]
    assert ops._DISPATCH not in json.dumps(public)

    for change in ("name", "member", "evidence", "phase"):
        other = deepcopy(state)
        if change == "name":
            other["data"]["source_path"] = "different"
        elif change == "member":
            other["data"][ops._DISPATCH]["member"] = "e" * 32
        elif change == "evidence":
            other["evidence"]["verify"]["detail"] = "changed"
        else:
            other["phase"] = "retire"
            other["evidence"]["publish"] = {"published": True}
        with pytest.raises(ValueError, match="mutation intent"):
            ops._validate(other, state)

    # An attacker cannot turn an unsent claim into a retry or remove an
    # existing intent without invalidating the checkpoint authentication.
    changed = json.loads(checkpoint)
    del changed["state"]["data"][ops._DISPATCH]
    pin.write_text(json.dumps(changed))
    with pytest.raises(ValueError, match="unauthenticated operation checkpoint"):
        turn()
    pin.write_bytes(checkpoint)
    assert turn()["phase"] == "retire"
    assert ops._DISPATCH not in json.loads(pin.read_bytes())["state"]["data"]


@pytest.mark.parametrize(
    "operation", ["migrate", "rotate", "rewrap", "restore", "retire"]
)
def test_local_writer_rechecks_controls_after_report_assembly(
    case, operation, monkeypatch
):
    owner, plan, pin, turn = case
    # Managed local files use the controller without a replica admission hook.
    monkeypatch.delattr(Owner, "admit")
    plan["operation"] = operation
    writer = "retire" if operation == "retire" else "publish"
    for _ in range(7):
        if (before := turn())["phase"] == writer:
            break
    else:
        pytest.fail("did not reach the verified writer")

    def write(ctx, data):
        assert ctx.evidence["verify"] == {"verified": True}
        ctx.before_dispatch()
        return owner._step(ctx, data)

    setattr(owner, writer, write)
    issued = []
    report = ops.Cursor.report

    def assemble(cursor):
        issued.append(report(cursor))
        return issued[-1]

    def current():
        if issued:
            raise ValueError("control input changed")

    with monkeypatch.context() as patch:
        patch.setattr(ops.Cursor, "report", assemble)
        with pytest.raises(ValueError, match="control input changed"):
            turn(approval=before.get("required_approval"), check_current=current)

    # The receipt was committed before the response was lost. A new worker
    # can observe the verified cut without submitting the writer again.
    saved = pin.read_bytes()
    assert issued == [turn(action="status")]
    assert not issued[0]["claimed"] and issued[0]["error"] is None
    assert pin.read_bytes() == saved
    assert turn()["finished"]
    assert [(phase, retry) for phase, retry in owner.started if phase == writer] == [
        (writer, False)
    ]


def test_dry_run_rejects_an_unrecordable_plan(case):
    owner, _, pin, turn = case
    description = owner.describe()
    description["dependencies"] = ["x" * 1024] * (ops.MAX_CHECKPOINT // 1024)
    owner.describe = lambda: description
    for action in ("plan", "status", "advance"):
        with pytest.raises(ValueError, match="checkpoint budget"):
            turn(action=action)
    assert not pin.exists() and not owner.started


def test_verified_progress_must_leave_room_for_writer_and_controls(case):
    owner, _, pin, turn = case
    while (before := turn())["phase"] != "verify":
        pass
    checkpoint = json.loads(pin.read_bytes())
    checkpoint["state"].update(
        phase="publish", data={"private": ""}, evidence={"verify": {"verified": True}}
    )
    # The receipt itself fits, but the following writer intent would not.
    available = ops.MAX_CHECKPOINT - len(ops._json(checkpoint))
    padding = available - 100

    def verify(ctx, data):
        return ops.Step({"private": "x" * padding}, evidence={"verified": True})

    owner.verify = verify
    with pytest.raises(ops.OperationFailed) as failure:
        turn()
    assert "checkpoint budget" in str(failure.value.__cause__)
    assert failure.value.report["phase"] == before["phase"]
    assert failure.value.report["progress"] == before["progress"]

    padding -= 256
    assert turn()["phase"] == "publish"

    def interrupted(ctx, data):
        ctx.before_dispatch()
        raise ops.ObservationUnavailable

    owner.publish = interrupted
    with pytest.raises(ops.OperationFailed) as failure:
        turn()
    assert failure.value.report["error"] == "observation_unavailable"
    assert turn(action="pause")["claimed"] and not turn(action="resume")["paused"]
    owner.publish = owner._step
    assert turn()["phase"] == "retire"


def test_mandatory_recovery_before_publication(case):
    owner, plan, pin, turn = case
    owner.verify = lambda ctx, data: ops.Step(data)
    for _ in range(4):
        turn()
    with pytest.raises(ops.OperationFailed, match="rejected") as failed:
        turn()
    assert failed.value.report["phase"] == "verify"
    assert "publish" not in {phase for phase, _ in owner.started}
    with pytest.raises(ValueError, match="plan"):
        ops.run(dict(plan, backend="raft"), pin, **turn.keywords)


@pytest.mark.parametrize(
    "receipt",
    [
        {"": True},
        {"rejoin\n": True},
        {"requires_cold_rejoin": 1},
        {"requires_cold_rejoin": "true"},
        {"requires_cold_rejoin": True, "requires_stopped_recovery": 1},
        {"requires_stopped_recovery": True},
    ],
)
def test_invalid_publication_cannot_suppress_operator_gates(case, cli_turn, receipt):
    owner, _, _, _ = case
    owner.publish = lambda ctx, data: ops.Step(data, evidence=receipt)
    report = cli_turn("advance", "--max-turns", "10", code=1)
    assert report["phase"] == "publish" and report["error"] == "rejected"
    assert report["claimed"] and report["publication_started"]
    assert report["evidence"] == {"verify": {"verified": True}}
    assert cli_turn("status") == report
    owner.publish = owner._step
    assert cli_turn("advance", "--max-turns", "2")["finished"]
    assert owner.started[-2:] == [("publish", True), ("retire", False)]


def test_verified_rejoin_requirement_survives_publication_and_resume(case, cli_turn):
    owner, _, _, _ = case
    gate = {"requires_cold_rejoin": True}
    owner.verify = lambda ctx, data: ops.Step(data, evidence=gate)
    owner.publish = lambda ctx, data: ops.Step(data, evidence={"published": True})
    failed = cli_turn("advance", "--max-turns", "10", code=1)
    assert failed["phase"] == "publish" and failed["error"] == "rejected"
    owner.publish = owner.verify
    pending = cli_turn("advance", "--max-turns", "10")
    assert pending["wait_for"] == "cold_rejoin"
    assert cli_turn("pause")["wait_for"] == "resume"
    assert cli_turn("resume")["wait_for"] == "cold_rejoin"
    owner.retire = owner.verify
    failed = cli_turn("advance", code=1)
    assert failed["error"] == "rejected" and failed["wait_for"] == "cold_rejoin"
    owner.retire = lambda ctx, data: ops.Step(data, evidence={"cold_recovery": True})
    assert cli_turn("advance")["finished"]


@pytest.mark.parametrize("cli_turn", [("raft", "rotate", "")], indirect=True)
def test_stopped_recovery_must_be_checkpointed_before_cold_rejoin(case, cli_turn):
    owner, _, _, _ = case
    gates = {"requires_cold_rejoin": True, "requires_stopped_recovery": True}
    owner.publish = lambda ctx, data: ops.Step(
        dict(data, stopped_verified=True), evidence=gates
    )
    failed = cli_turn("advance", "--max-turns", "10", code=1)
    assert failed["phase"] == "publish" and failed["error"] == "rejected"
    owner.publish = lambda ctx, data: ops.Step(data, evidence=gates)
    assert cli_turn("advance", "--max-turns", "10")["wait_for"] == "stopped_recovery"
    owner.retire = lambda ctx, data: ops.Step(
        dict(data, stopped_verified=True), evidence={"cold_recovery": True}
    )
    failed = cli_turn("advance", code=1)
    assert failed["error"] == "rejected" and failed["wait_for"] == "stopped_recovery"
    owner.retire = lambda ctx, data: ops.Step(
        dict(data, stopped_verified=1), done=False
    )
    assert cli_turn("advance", code=1)["error"] == "rejected"
    owner.retire = lambda ctx, data: ops.Step(
        dict(data, stopped_verified=True), done=False
    )
    stopped = cli_turn("advance", "--max-turns", "10")
    assert (
        stopped["wait_for"] == "cold_rejoin" and stopped["progress"]["stopped_verified"]
    )
    assert cli_turn("status") == stopped
    owner.retire = lambda ctx, data: ops.Step(data, evidence={"cold_recovery": True})
    assert cli_turn("advance")["finished"]


@pytest.mark.parametrize("cli_turn", [("raft", "retire", "")], indirect=True)
def test_retirement_approval_cannot_mask_an_outstanding_rejoin(case, cli_turn):
    owner, _, _, _ = case
    owner.publication["requires_cold_rejoin"] = True
    failed = cli_turn("advance", "--max-turns", "10", code=1)
    assert failed["phase"] == "publish" and failed["error"] == "rejected"
    assert "required_approval" not in failed


def test_retirement_requires_checkpoint_bound_evidence(case):
    owner, plan, pin, turn = case
    plan["operation"] = "retire"
    for _ in range(6):
        observed = turn()
    assert observed["phase"] == "retire"
    assert observed["wait_for"] == "retirement_approval"
    assert turn(action="pause")["wait_for"] == "resume"
    assert turn(action="resume")["wait_for"] == "retirement_approval"
    for approval in (None, observed["checkpoint_sha256"]):
        with pytest.raises(ValueError, match="approval"):
            turn(approval=approval)
    owner.interrupt = "retire"
    with pytest.raises(Crash):
        turn(approval=observed["required_approval"])
    assert turn(approval=observed["required_approval"])["finished"]


def test_controls_require_real_admission_for_new_slots_and_completed_evidence(case):
    owner, plan, pin, turn = case
    loaded = []

    def load():
        loaded.append(True)
        return owner

    def status():
        return ops.run(
            plan,
            pin,
            adapter_factory=load,
            action="status",
            operator_secret=turn.keywords["operator_secret"],
        )

    assert status()["phase"] == "plan" and not pin.exists()
    assert loaded == [True]
    assert turn()["phase"] == "prepare" and status()["phase"] == "prepare"
    assert loaded == [True]
    while not turn()["finished"]:
        pass

    def stale(*args):
        raise ValueError("expired evidence")

    owner.check_completed = stale
    with pytest.raises(ValueError, match="expired evidence"):
        status()
    assert loaded == [True, True]


def test_leadership_and_quorum_rechecked_on_resume(case):
    owner, plan, pin, turn = case
    plan["backend"] = "quepaxa"
    owner.serving = False
    with pytest.raises(ops.OperationFailed, match="busy"):
        turn()
    assert owner.started == []
    owner.serving = True
    owner.block = True
    with pytest.raises(ops.OperationFailed, match="busy"):
        turn()
    assert turn(action="status")["turns"] == 0
    owner.block = False
    assert turn()["turns"] == 1
    assert owner.started[-1] == ("validate", True)


@pytest.mark.parametrize("bad_id", ["0" * 32, "AA" * 16, "ab" * 15, "unrelated"])
def test_controller_validates_slot_identity_before_open(case, monkeypatch, bad_id):
    _, plan, pin, turn = case

    def unexpected_open(*args):
        pytest.fail("opened an invalid operation slot")

    monkeypatch.setattr(ops, "locked_checkpoint_directory", unexpected_open)
    with pytest.raises(ValueError, match="operation ID"):
        ops.run(
            dict(plan, operation_id=bad_id),
            pin.with_name(bad_id + ".json"),
            action="status",
            **turn.keywords,
        )


def test_binds_plan_limits_location_and_secret(case, tmp_path):
    owner, plan, pin, turn = case
    turn()
    with pytest.raises(ValueError, match="unauthenticated"):
        turn(operator_secret=os.urandom(32))
    altered = deepcopy(plan)
    altered["limits"]["max_rows"] = 1
    with pytest.raises(ValueError, match="plan"):
        ops.run(altered, pin, **turn.keywords)
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    moved = other / pin.name
    pin.rename(moved)
    with pytest.raises(ValueError, match="location"):
        ops.run(plan, moved, **turn.keywords)
    moved.rename(pin)
    pin.chmod(0o640)
    with pytest.raises(ValueError, match="invalid operation checkpoint"):
        turn()


def test_concurrent_advance_cannot_enter_owner(case):
    owner, plan, pin, turn = case

    def nested(ctx, data):
        with pytest.raises(BlockingIOError):
            turn()
        return ops.Step(data)

    owner.prepare = nested
    turn()
    assert turn()["phase"] == "execute"


@pytest.mark.parametrize("fault", ["deadline", "authority", "lost_reply"])
def test_receipt_rechecks_invocation_across_both_syncs(case, monkeypatch, fault):
    owner, _, _, turn = case
    now = time.monotonic()
    expired = False
    sync = os.fsync

    def delay(fd):
        nonlocal expired
        sync(fd)
        # Trigger after the adapter has returned, either before replacing
        # the claim or while flushing the newly published directory entry.
        directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        if owner.started and directory == (fault == "lost_reply"):
            expired = True

    def current():
        if expired and fault == "authority":
            raise ValueError("control input changed")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", delay)
        patch.setattr(
            time,
            "monotonic",
            lambda: now + 10 if expired and fault != "authority" else now,
        )
        if fault == "lost_reply":
            with pytest.raises(ops.RecoveryDeadlineExceeded):
                turn(deadline=now + 5)
        else:
            with pytest.raises(ops.OperationFailed) as caught:
                turn(deadline=now + 5, check_current=current)
            reason = "deadline" if fault == "deadline" else "rejected"
            assert caught.value.report["error"] == reason
    assert expired
    observed = turn(action="status")
    if fault == "lost_reply":
        assert observed["phase"] == "prepare" and not observed["claimed"]
        assert turn()["phase"] == "execute"
        assert owner.started[-1] == ("prepare", False)
    else:
        assert observed["phase"] == "validate" and observed["claimed"]
        assert turn()["phase"] == "prepare"
        assert owner.started[-1] == ("validate", True)


def test_receipt_inventory_cannot_outlive_its_admission(case):
    owner, _, _, turn = case

    def check_inventory():
        # Inventory completed, but a new term started during the scan.
        owner.term += 1

    def validate(ctx, data):
        return replace(owner._step(ctx, data), check_receipt=check_inventory)

    owner.validate = validate
    with pytest.raises(ops.OperationFailed) as rejected:
        turn()
    report = rejected.value.report
    assert report["error"] == "busy" and report["claimed"]
    assert report["phase"] == "validate" and not report["evidence"]
    owner.validate = owner._step
    assert turn()["phase"] == "prepare"
    assert owner.started == [("validate", False), ("validate", True)]


def test_lost_authority_during_receipt_sync_preserves_writer_intent(case, monkeypatch):
    owner, _, pin, turn = case
    while turn()["phase"] != "publish":
        pass
    writes = []

    def publish(ctx, data):
        ctx.before_dispatch()
        if not ctx.dispatched():
            writes.append(ctx.operation_id)
        return owner._step(ctx, data)

    owner.publish = publish
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "retire", lambda: setattr(owner, "term", 2))
        with pytest.raises(ops.OperationFailed) as rejected:
            turn()
    report = rejected.value.report
    assert report["error"] == "busy" and report["claimed"]
    assert report["phase"] == "publish" and "publish" not in report["evidence"]
    assert ops._DISPATCH in json.loads(pin.read_bytes())["state"]["data"]
    assert turn()["phase"] == "retire" and len(writes) == 1
    assert ops._DISPATCH not in json.loads(pin.read_bytes())["state"]["data"]


def test_expired_publish_intent_does_not_close_cancellation(case, monkeypatch):
    owner, _, _, turn = case
    for _ in range(5):
        ready = turn()
    assert ready["phase"] == "publish" and not ready["publication_started"]
    now = time.monotonic()
    sync = os.fsync

    def delay(fd):
        sync(fd)
        if stat.S_ISREG(os.fstat(fd).st_mode):
            monkeypatch.setattr(time, "monotonic", lambda: now + 10)

    monkeypatch.setattr(os, "fsync", delay)
    with pytest.raises(ops.RecoveryDeadlineExceeded):
        turn(deadline=now + 5)
    assert turn(action="status") == ready
    assert turn(action="cancel")["phase"] == "cancelled"
    assert not any(phase == "publish" for phase, _ in owner.started)


def test_directory_privacy_is_rechecked_after_adapter_work(case):
    owner, _, pin, turn = case

    def changed(ctx, data):
        pin.parent.chmod(0o750)
        return ops.Step(data)

    owner.validate = changed
    try:
        with pytest.raises(ValueError, match="private operation directory"):
            turn()
    finally:
        pin.parent.chmod(0o700)
    assert turn(action="status")["phase"] == "validate"
    owner.validate = owner._step
    assert turn()["phase"] == "prepare"
    assert owner.started[-1] == ("validate", True)


def test_timeout_before_or_during_execution_keeps_prior_checkpoint(case):
    owner, plan, pin, turn = case
    with pytest.raises(Exception, match="deadline"):
        turn(deadline=time.monotonic() - 1)
    assert not pin.exists()

    def expire(ctx, data):
        raise TimeoutError("sensitive diagnostic")

    owner.validate = expire
    with pytest.raises(ops.OperationFailed, match="deadline") as failure:
        turn()
    assert "sensitive" not in json.dumps(failure.value.report)
    assert failure.value.report["turns"] == 0
    owner.validate = owner._step
    assert turn()["phase"] == "prepare"


@pytest.mark.parametrize("phase", ("prepare", "publish"))
def test_partial_cohort_cancellation_respects_publication_boundary(case, phase):
    owner, _, _, turn = case
    setattr(owner, f"incremental_{phase}", True)
    setattr(owner, phase, lambda ctx, data: ops.Step(dict(data, members=1), done=False))
    for _ in range(8):
        if turn()["phase"] == phase:
            break
    else:
        pytest.fail("did not reach incremental phase")
    progress = turn()
    assert progress["phase"] == phase and not progress["claimed"]
    assert not progress["finished"]
    if phase == "publish":
        with pytest.raises(ValueError, match="authorized"):
            turn(action="cancel")
        owner.publish = owner._step
        assert turn()["phase"] == "retire"
    else:
        assert turn(action="cancel")["phase"] == "cancelled"


@pytest.mark.parametrize(
    "error,code",
    [(ops.VerificationError, "rejected"), (ops.RecoveryDeadlineExceeded, "deadline")],
)
def test_invalid_evidence_is_not_a_timeout(case, error, code):
    owner, _, _, turn = case

    def reject(ctx, data):
        raise error("private provider details")

    owner.validate = reject
    with pytest.raises(ops.OperationFailed) as failure:
        turn()
    assert failure.value.report["error"] == code
    assert "private" not in json.dumps(failure.value.report)
    assert turn(action="status")["error"] == code


@pytest.mark.parametrize(
    "backend,operation,job_id,visible",
    [
        ("raft", "restore", "9007199254740993", True),
        ("quepaxa", "migrate", "9223372036854775807", True),
        ("local", "restore", "1", False),
        ("hot_standby", "recover", "1", False),
        ("hot_standby", "restore", "1", True),
        ("hot_standby", "migrate", "1", True),
        ("quepaxa", "rewrap", "1", False),
        ("raft", "restore", 1, False),
        ("raft", "restore", "007", False),
        ("raft", "restore", "9223372036854775808", False),
        ("quepaxa", "migrate", "9" * 20, False),
        ("raft", "restore", "/private/input", False),
    ],
)
def test_progress_exposes_only_replicated_restore_job_ids(
    case, backend, operation, job_id, visible
):
    owner, plan, _, turn = case
    plan.update(backend=backend, operation=operation)
    owner.validate = lambda ctx, data: ops.Step(
        dict(data, job_id=job_id, path="private")
    )
    report = turn()
    if report["phase"] == "validate":
        report = turn()
    assert report["phase"] == "prepare"
    assert report["progress"] == ({"job_id": job_id} if visible else {})
    assert turn(action="status") == report
    assert "private" not in json.dumps(report)


def test_operation_discovery_and_dispatch_are_one_contract(capsys):
    import encryption_operation as cli
    from recovery import operation_managed

    assert cli.main(["capabilities"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["version"] == 1
    assert report["phases"] == list(ops.PHASES)
    assert report["actions"] == list(ops.ACTIONS)
    assert report["terminal"] == list(ops.TERMINAL)
    assert report["gates"] == list(ops.GATES)
    rows = report["capabilities"]
    indexed = {(r["backend"], r["operation"], r["spec_scope"] or ""): r for r in rows}
    assert len(rows) == len(indexed) == len(tuple(cli._capabilities()))
    assert indexed.keys() == cli.ROUTES.keys()
    routes = {(b, op): row for (b, op, scope), row in indexed.items() if not scope}
    explicit = {key for key in indexed if key[2]}
    assert explicit == {
        ("raft", "rewrap", "detached_voter"),
        ("quepaxa", "rewrap", "detached_voter"),
        ("raft", "recover", "detached_voter"),
        ("quepaxa", "recover", "detached_voter"),
        ("local", "rotate", "portable_archive"),
        ("local", "rewrap", "portable_archive"),
    }
    for key in explicit:
        row = indexed[key]
        assert row["scope"] == row["spec_scope"]
        assert not row["cold_rejoin"] and not row["cohort"]
    assert set(operation_managed.ADAPTERS) | {"restore", "reconcile"} == set(ops.KINDS)
    for backend, allowed in (
        ("local", set(ops.KINDS)),
        ("raft", {"migrate", "restore", "rewrap", "rotate", "retire"}),
        ("quepaxa", {"migrate", "restore", "rewrap", "rotate", "retire"}),
        ("hot_standby", {"recover", "rewrap", "retire", "migrate", "restore"}),
    ):
        assert {op for b, op in routes if b == backend} == allowed
        for operation in ops.KINDS:
            plan = dict(backend=backend, operation=operation, spec={})
            if operation not in allowed:
                with pytest.raises(ValueError, match="unsupported replication"):
                    cli.implementation(plan, None)
                continue
            row = routes[backend, operation]
            assert row["cohort"] == (backend == "local" and operation != "reconcile")
            assert row["cold_rejoin"] == (
                backend != "local" and operation not in ("recover", "retire")
            )
            if not row["cohort"]:
                plan["spec"]["members"] = []
                with pytest.raises(ValueError, match="unsupported operation scope"):
                    cli.implementation(plan, None)
    assert {b for b, op in routes} == set(ops.BACKENDS)
    for operation in ("migrate", "restore", "rewrap"):
        assert cli.ROUTES["raft", operation, ""] == cli.ROUTES["quepaxa", operation, ""]


@pytest.mark.parametrize("backend", ops.BACKENDS)
@pytest.mark.parametrize("operation", ops.KINDS)
@pytest.mark.parametrize(
    "scope",
    [None, False, 0, "", [], {}, "unknown", "detached_voter", "portable_archive"],
)
def test_scope_is_unambiguous_before_opening_any_store(backend, operation, scope):
    import encryption_operation as cli

    if scope and type(scope) is str and (backend, operation, scope) in cli.ROUTES:
        spec = dict(scope=scope, members=[])
    else:
        spec = dict(scope=scope)
    with pytest.raises(ValueError, match="scope"):
        cli.implementation(dict(backend=backend, operation=operation, spec=spec), None)


@pytest.mark.parametrize("action", ("status", "plan", "advance"))
@pytest.mark.parametrize("at_output", (False, True))
def test_expired_completed_evidence_is_never_reissued(case, action, at_output):
    owner, _, path, turn = case
    for _ in range(8):
        result = turn()
        if result["finished"]:
            break
    assert result["phase"] == "complete"
    receipt = path.read_bytes()
    verified = []

    def check():
        if len(verified) > 1:
            raise ValueError("external evidence expired")

    def validate(report, deadline, current):
        current()
        assert report == result
        verified.append(deadline)
        if at_output:
            return check
        check()

    owner.check_completed = validate
    assert turn(action=action) == result
    with pytest.raises(ValueError, match="external evidence expired"):
        turn(action=action)
    assert len(verified) == 2
    assert path.read_bytes() == receipt


def test_nested_reports_inherit_budget_and_cannot_extend_deadline(case, monkeypatch):
    import subprocess
    from recovery import native, operation_control

    owner, plan, _, turn = case
    budget = plan["limits"]
    deadline = time.monotonic() + 5
    calls = []

    def bounded(command, *, timeout, memory_bytes, **kwargs):
        assert 0 < timeout <= 5
        calls.append(memory_bytes)
        return subprocess.CompletedProcess(command, 0, b'{"proof":true}')

    monkeypatch.setattr(native, "_bounded_report", bounded)
    monkeypatch.setattr(
        native.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("unbounded maintenance report"),
    )

    def validate(ctx, data):
        assert operation_control.current().deadline == deadline
        assert native.native_report(["read"], 300) == {"proof": True}
        assert native.native_report(
            ["read"], deadline=deadline + 3600, memory_bytes=budget["memory_bytes"] * 2
        ) == {"proof": True}
        with operation_control.admitted(
            deadline, dict(budget, memory_bytes=budget["memory_bytes"] // 2)
        ):
            assert native.native_report(["read"], 300) == {"proof": True}
        return ops.Step(data)

    owner.validate = validate
    assert turn(deadline=deadline)["phase"] == "prepare"
    assert calls == [budget["memory_bytes"]] * 2 + [budget["memory_bytes"] // 2]
    assert operation_control.current() is None


@pytest.mark.parametrize("field", ["max_rows", "memory_bytes", "max_bytes", "deadline"])
def test_child_operation_may_only_narrow_invocation_limits(case, field):
    from recovery import operation_control

    owner, plan, _, turn = case

    def validate(ctx, data):
        limits = dict(plan["limits"], deadline=ctx.deadline)
        limits[field] += 1
        with pytest.raises(ValueError, match="exceeds parent"):
            operation_control.worker_arguments(replace(ctx, **{field: limits[field]}))
        with operation_control.admitted(limits.pop("deadline"), limits):
            pytest.fail("admitted a child beyond its parent")
        return ops.Step(data)

    owner.validate = validate
    with pytest.raises(ops.OperationFailed, match="rejected") as stopped:
        turn()
    assert stopped.value.report["phase"] == "validate"
    assert operation_control.current() is None


@pytest.fixture
def observation(case):
    import hashlib
    from types import SimpleNamespace
    from recovery.operation_observer import Observer

    _, plan, path, _ = case
    directory = path.resolve().parent / "observations"
    directory.mkdir(mode=0o700)
    secret = path.parent / "observe"
    secret.write_bytes(os.urandom(32))
    secret.chmod(0o600)
    plan.update(
        backend="raft",
        operation="rewrap",
        spec=dict(
            observer_dir=str(directory),
            observer_secret=str(secret),
            observer_sha256=hashlib.sha256(secret.read_bytes()).hexdigest(),
        ),
    )
    adapter = SimpleNamespace(**plan)
    ctx = ops.Context(
        operation_id=plan["operation_id"],
        phase="verify",
        deadline=time.monotonic() + 30,
        check_current=lambda: None,
        evidence={},
        retry=False,
        **plan["limits"],
    )
    return Observer(b"test/observation/"), adapter, ctx, directory


@pytest.mark.parametrize("mailbox", [True, False])
def test_observer_inherits_member_limits_and_challenge_expiry(observation, mailbox):
    from contextlib import nullcontext
    from recovery import operation_control
    from recovery.evidence import canonical_json_sha256

    observer, adapter, ctx, directory = observation
    active = []
    deadline = time.monotonic_ns() + 2_000_000_000

    def capture(challenge):
        turn = operation_control.current()
        active.append(
            (turn, challenge["deadline"], operation_control.request_timeout(5))
        )
        return {"healthy": True}

    def reply(challenge):
        return [canonical_json_sha256(challenge), capture(challenge)]

    server = observer.serve(vars(adapter), capture) if mailbox else nullcontext()
    with operation_control.admitted(ctx.deadline, adapter.limits) as parent, server:
        sample = observer.sample(
            adapter, ctx, observe=None if mailbox else reply, deadline=deadline
        )
        assert sample == {"healthy": True}
        assert operation_control.current() is parent
    [(turn, cutoff, timeout)] = active
    assert cutoff == deadline and 0 < timeout <= 2
    assert turn == operation_control.Budget(
        deadline / 1e9, disposable_readers=True, **adapter.limits
    )
    assert not list(directory.iterdir())


def test_withdrawing_observer_request_cancels_nested_reads(observation):
    import threading
    from recovery import operation_control

    observer, adapter, ctx, directory = observation
    started, stopped = threading.Event(), threading.Event()

    def capture(_):
        started.set()
        try:
            while not stopped.wait(0.01):
                operation_control.check()
        except InterruptedError:
            stopped.set()
            raise

    def cancel():
        if started.is_set():
            raise InterruptedError("revoked")

    with observer.serve(vars(adapter), capture):
        with pytest.raises(InterruptedError, match="revoked"):
            observer.sample(adapter, replace(ctx, check_current=cancel))
        assert stopped.wait(1)
    assert not list(directory.iterdir())


@pytest.mark.parametrize("after_rename", [True, False])
def test_observation_withdrawn_during_sync(observation, monkeypatch, after_rename):
    observer, adapter, ctx, directory = observation
    sync = os.fsync
    withdrawn = False

    def revoke(fd):
        nonlocal withdrawn
        sync(fd)
        if stat.S_ISDIR(os.fstat(fd).st_mode) == after_rename:
            withdrawn = True

    def check():
        if withdrawn:
            raise InterruptedError("revoked")

    monkeypatch.setattr(os, "fsync", revoke)
    with pytest.raises(InterruptedError, match="revoked"):
        observer.sample(adapter, replace(ctx, check_current=check))
    assert not list(directory.iterdir())


def test_report_budget_counts_encoded_bytes_and_final_newline(case):
    from recovery import operation_control
    from recovery.evidence import VerificationError

    _, plan, _, _ = case
    report = {"checks": ["reopened", "retained", "𐅂"]}
    expected = json.dumps(report, sort_keys=True)
    with operation_control.admitted(time.monotonic() + 1, plan["limits"]):
        assert (
            operation_control.encode_report(report, limit=len(expected) + 1) == expected
        )
        with pytest.raises(VerificationError, match="report exceeds"):
            operation_control.encode_report(report, limit=len(expected))


@pytest.mark.parametrize("value", ["x" * 2048, "𐅂" * 1024, "\x01" * 1024])
def test_oversized_receipt_rejected_before_full_encoding(case, monkeypatch, value):
    from recovery import operation_control

    _, plan, _, _ = case
    monkeypatch.setattr(
        json.JSONEncoder, "iterencode", lambda *_: pytest.fail("encoded")
    )
    with (
        operation_control.admitted(time.monotonic() + 1, plan["limits"]),
        pytest.raises(operation_control.ReportTooLarge),
    ):
        operation_control.encode_report({"evidence": value}, limit=2048)


@pytest.mark.parametrize("source_check", [None, lambda: None])
def test_disposable_native_scans_poll_stop_requests_but_writers_keep_the_lease(
    case, monkeypatch, source_check
):
    import subprocess
    from types import SimpleNamespace
    from recovery import native, operation_control

    _, plan, _, _ = case
    calls = []
    previous = signal.getsignal(signal.SIGTERM)

    def process(command, **kwargs):
        calls.append(tuple(command))
        if command[0] == "writer":
            assert "read_check" not in kwargs
            return subprocess.CompletedProcess(command, 0, b"{}")
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler) and handler != previous
        handler(signal.SIGTERM, None)
        kwargs["read_check"]()
        pytest.fail("a stopped reader released a result")

    monkeypatch.setattr(native, "_bounded_report", process)
    args = SimpleNamespace(**plan["limits"])
    with pytest.raises(InterruptedError):
        with operation_control.offline(args) as budget:
            native.native_report(["writer"], timeout=1)
            with operation_control.offline(args, disposable_readers=True):
                with budget.after_reserving(1):
                    native.native_report(["reader"], timeout=1, read_check=source_check)
    assert calls == [("writer",), ("reader",)]
    assert signal.getsignal(signal.SIGTERM) == previous
    assert operation_control.current() is None


@pytest.mark.parametrize("method", ["hash", "stream"])
@pytest.mark.parametrize("stop", ["signal", "deadline"])
def test_inventory_reads_stop_within_the_admitted_turn(monkeypatch, method, stop):
    from recovery import evidence, operation_control

    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)

    class Reader:
        reads = 0

        def read1(self, size):
            nonlocal now
            self.reads += 1
            if stop == "signal":
                signal.raise_signal(signal.SIGTERM)
            else:
                now += 2
            return b"x" * min(1, size)

        def readinto1(self, buffer):
            buffer[:1] = self.read1(1)
            return 1

        def read(self, size):
            raise AssertionError("unexpected read beyond cutoff")

    reader = Reader()
    limits = dict(max_rows=1, max_bytes=100, memory_bytes=4 << 20, concurrency=1)
    expected = (
        InterruptedError if stop == "signal" else evidence.RecoveryDeadlineExceeded
    )
    with operation_control.interrupt_checks():
        with pytest.raises(expected):
            with operation_control.admitted(101.0, limits):
                if method == "hash":
                    # Nested snapshot scans did not receive a deadline argument.
                    evidence.hash_generation(reader, 16)
                else:
                    # A leaf must not extend its parent deadline.
                    list(evidence.bounded_recovery_chunks(reader, 16, 200.0))
    assert reader.reads == 1


@pytest.mark.parametrize("stop", ["signal", "deadline"])
def test_tree_revalidation_cannot_swallow_interruption(tmp_path, monkeypatch, stop):
    from recovery import evidence, generations, operation_control

    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    (tmp_path / "payload").write_bytes(b"")
    calls = []

    def check_member(path, _info):
        nonlocal now
        calls.append(path)
        if len(calls) == 2:
            if stop == "signal":
                signal.raise_signal(signal.SIGTERM)
            else:
                now += 2

    pin = generations.root_generation(tmp_path, 0, check_member=check_member)
    limits = dict(max_rows=1, max_bytes=1, memory_bytes=4 << 20, concurrency=1)
    expected = (
        InterruptedError if stop == "signal" else evidence.RecoveryDeadlineExceeded
    )
    with operation_control.interrupt_checks():
        with pytest.raises(expected):
            with operation_control.admitted(101.0, limits):
                pin.matches(tmp_path)
                pytest.fail("returned a decision after the operation was interrupted")
    assert len(calls) == 2


def test_tree_walk_budgets_include_empty_directories_and_release_siblings(tmp_path):
    from recovery import generations, operation_control

    # A byte-only or file-count-only bound would admit both trees.
    wide = tmp_path / "wide"
    wide.mkdir()
    for index in range(128):
        (wide / str(index)).mkdir()
    deep = tmp_path / "deep"
    (deep / "/".join(["d"] * 65)).mkdir(parents=True)
    limits = dict(max_rows=1, max_bytes=1, memory_bytes=4 << 20, concurrency=1)
    with operation_control.admitted(time.monotonic() + 15, limits):
        assert generations.root_generation(wide, 0).matches(wide)
        with pytest.raises(ValueError, match="memory budget"):
            generations.root_generation(deep, 0)
        (wide / "payload").write_bytes(b"ab")
        with pytest.raises(ValueError, match="scan limits"):
            generations.root_generation(wide, 10)


def test_inherited_native_timeout_records_a_retryable_deadline(case, monkeypatch):
    import subprocess
    from recovery import native

    owner, _, _, turn = case

    def expired(command, **opts):
        raise subprocess.TimeoutExpired(command, opts["timeout"])

    def validate(ctx, progress):
        return native.native_report(["private"], timeout=1)

    monkeypatch.setattr(native, "_bounded_report", expired)
    owner.validate = validate
    with pytest.raises(ops.OperationFailed) as failure:
        turn()
    assert failure.value.report["error"] == "deadline"
    assert "private" not in json.dumps(failure.value.report)
    assert turn(action="status")["phase"] == "validate"


def test_sdk_dispatch_cannot_extend_parent_budget(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock
    from recovery import lifecycle, operation_control

    now = 50.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    limits = dict(max_rows=1, max_bytes=1024, memory_bytes=4 << 20, concurrency=1)
    plan = dict(
        operation="rotate",
        operation_id="1" * 32,
        expected_file_id="2" * 32,
        file_key_id="next",
        field_key_id="field",
        max_rows=1,
    )
    table = Mock()
    table.rekey_field.return_value = dict(
        cancelled=False, complete=False, rows_copied=1
    )
    with operation_control.admitted(now + 2, limits):
        now += 1.5
        lifecycle.rotation_window(
            table, plan, {}, b"", lambda: None, deadline=500, memory_bytes=64 << 20
        )
        call = table.rekey_field.call_args.kwargs
        assert (call["timeout_ms"], call["max_batch_bytes"]) == (500, 1 << 20)
        assert lifecycle._native_timeout(None) == {"timeout_ms": 500}
        with pytest.raises(ValueError, match="rotation exceeds row limit"):
            lifecycle.rotation_window(
                table, dict(plan, max_rows=2), {}, b"", lambda: None, deadline=500
            )
        table.rekey_field.assert_called_once()
        with pytest.raises(ValueError, match="migration exceeds row limit"):
            lifecycle.migration_window(
                table,
                {},
                b"",
                lambda: None,
                SimpleNamespace(max_rows=2),
                (),
                operation_id=plan["operation_id"],
                after=0,
            )
        table.migrate_plaintext_table.assert_not_called()
        with pytest.raises(ValueError, match="file rewrap exceeds byte limit"):
            lifecycle.dispatch_file_rewrap(
                table,
                {},
                b"",
                plan["operation_id"],
                None,
                publishing=False,
                allowance=1025,
                deadline=500,
            )
        table.rewrap_key.assert_not_called()


def test_native_operation_reports_forward_absolute_deadline_and_memory_limit():
    """A relative timeout alone can restart the clock after staging or setup."""
    import ast
    from pathlib import Path

    reports = {"native_report", "run_command"}
    found = set()
    for path in (Path(__file__).parent / "recovery").glob("operation*.py"):
        tree = ast.parse(path.read_text())
        imports = {
            item.asname or item.name: item.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            and node.module in ("native", "recovery.native")
            for item in node.names
        }
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if isinstance(node.func, ast.Name):
                name = imports.get(node.func.id)
            elif isinstance(node.func, ast.Attribute):
                name = node.func.attr
            else:
                continue
            if name not in reports:
                continue
            found.add(name)
            options = {kw.arg: kw.value for kw in node.keywords}
            required = {"deadline"}
            # Writers with discarded output have no report buffer to bound.
            output = options.get("stdout")
            if name == "native_report" or (
                output is not None
                and not (isinstance(output, ast.Attribute) and output.attr == "DEVNULL")
            ):
                required.add("memory_bytes")
            for key in required:
                value = options.get(key)
                assert value is not None and not (
                    isinstance(value, ast.Constant) and value.value is None
                ), f"missing {key} for {name} at {path.name}:{node.lineno}"
    assert found == reports


def test_managed_mutations_share_the_lifecycle_dispatchers():
    """Public commands and fleet adapters cannot add an independent SDK writer."""
    import ast
    from pathlib import Path

    scripts = Path(__file__).parent
    owner = scripts / "recovery/lifecycle.py"
    methods = {
        "migrate_plaintext_table": 1,
        "finish_plaintext_migration": 1,
        "cancel_plaintext_copy": 1,
        "rekey_field": 2,  # one window or exact cancellation
        "rewrap_key": 3,  # file window, file cancellation, field envelope
        "verify_retired_file": 1,
        "reclaim_retired_file": 1,
    }
    found = {name: 0 for name in methods}
    for path in [*scripts.glob("*.py"), *(scripts / "recovery").rglob("*.py")]:
        if path.name.startswith("test_"):
            continue
        source = path.read_text()
        if not any(method in source for method in methods):
            continue
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call) or not isinstance(
                node.func, ast.Attribute
            ):
                continue
            method = node.func.attr
            if method not in methods:
                continue
            assert path == owner, f"uncontrolled {method} at {path.name}:{node.lineno}"
            found[method] += 1
            args = {kw.arg: kw.value for kw in node.keywords}
            if method == "migrate_plaintext_table":
                assert {"after_rows", "max_rows", "operation_id"} <= args.keys()
                assert ast.literal_eval(args["stage_only"]) is True
            if method == "finish_plaintext_migration":
                assert {"reservation", "publish", "timeout_ms"} <= args.keys()
            if method == "rekey_field" and "cancel" not in args:
                assert {"after_rows", "stage_only", "verified_successor"} <= args.keys()
            if method == "rewrap_key" and ast.literal_eval(node.args[0]) == "file":
                assert "operation_id" in args
                if "cancel" not in args:
                    assert {"stage_only", "max_file_bytes"} <= args.keys()
    assert found == methods
