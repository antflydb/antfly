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

"""One durable, idempotent maintenance turn per exclusive admission.

Claim each input before dispatch. Lost replies leave an intent that the
next worker reconciles against storage, even when publication committed.
Control requests take effect between turns, without interrupting writes.
"""

import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import stat
import subprocess
import time
from collections.abc import Callable
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path

from . import lifecycle, operation_control
from .operation_control import MAX_VERIFIERS
from .evidence import (
    RecoveryDeadlineExceeded,
    VerificationError,
    canonical_json_sha256 as digest,
    file_generation,
    publish_checkpoint_bytes,
    unique_fields,
)

PHASES = ("plan", "validate", "prepare", "execute", "verify", "publish", "retire")
TERMINAL = ("complete", "cancelled")
_RECOVERY_GATES = ("stopped_recovery", "cold_rejoin")
_RECOVERY_FIELDS = tuple(f"requires_{gate}" for gate in _RECOVERY_GATES)
GATES = ("resume", "retirement_approval", *_RECOVERY_GATES)
ACTIONS = ("plan", "status", "advance", "pause", "resume", "cancel")
KINDS = ("migrate", "rotate", "rewrap", "recover", "restore", "reconcile", "retire")
BACKENDS = ("local", "raft", "quepaxa", "hot_standby")
MAX_CHECKPOINT = 256 * 1024
_DISPATCH = "_dispatch_intent"
_ERRORS = (
    "deadline",
    "interrupted",
    "busy",
    "rejected",
    "io",
    "adapter",
    "observation_unavailable",
)
_TAG = b"antfly/encryption/operation/v1\0"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _number(value, minimum=1, maximum=2**63 - 1):
    return type(value) is int and minimum <= value <= maximum


def _text(value):
    return isinstance(value, str) and 0 < len(value) <= 1024 and value.isprintable()


def valid_operation_id(value):
    """Only a nonzero 16-byte identity may name a journal or member."""
    return (
        type(value) is str
        and re.fullmatch(r"[0-9a-f]{32}", value) is not None
        and int(value, 16) != 0
    )


def _json(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


@dataclass(frozen=True)
class Step:
    """Replace private progress, optionally returning public evidence."""

    data: dict
    done: bool = True
    evidence: dict | None = None
    # Read-only, turn-local validation after receipt sync. Never persisted
    # or required to replay an already committed receipt after detachment.
    check_receipt: Callable[[], None] | None = None


@dataclass(frozen=True)
class Context:
    operation_id: str
    phase: str
    deadline: float
    max_rows: int
    memory_bytes: int
    max_bytes: int
    check_current: Callable[[], None]
    evidence: dict
    retry: bool
    controller_sha256: str | None = None
    concurrency: int = 1
    dispatch_member: str | None = None
    save_dispatch: Callable[[str, int | None], None] | None = None
    dispatch_rows: int | None = None

    def dispatched(self, member=None):
        """A failed admission can claim a turn without reaching its writer."""
        return self.retry and self.dispatch_member == (member or self.operation_id)

    def before_dispatch(self, *, rows=None):
        """Durably bind one writer to the exact approved input after preflight."""
        self.check()
        require(self.phase != "cancel", "cannot dispatch during cancellation")
        if self.dispatched():
            require(
                (rows is None and self.dispatch_rows is None)
                or (
                    self.dispatch_rows is not None
                    and _number(rows, 1, self.dispatch_rows)
                ),
                "retry exceeds dispatched batch",
            )
        else:
            require(
                self.dispatch_member is None and self.save_dispatch is not None,
                "operation has no matching dispatch authority",
            )
            self.save_dispatch(self.operation_id, rows)
        self.check()

    def check(self):
        lifecycle.check_deadline(self.deadline)
        self.check_current()
        lifecycle.check_deadline(self.deadline)


def validate_plan(plan):
    """Validate the common envelope before loading a provider or opening a slot."""
    require(
        type(plan) is dict
        and set(plan)
        == {"version", "operation_id", "operation", "backend", "limits", "spec"}
        and _number(plan["version"], 1, 1)
        and valid_operation_id(plan["operation_id"])
        and plan["operation"] in KINDS
        and plan["backend"] in BACKENDS
        and type(plan["spec"]) is dict,
        "invalid maintenance plan",
    )
    operation_control.validate_limits(plan["limits"])


def describe(plan, adapter):
    validate_plan(plan)
    for field in ("operation", "backend", "spec"):
        require(
            getattr(adapter, field, plan[field]) == plan[field],
            "operation adapter scope mismatch",
        )
    limits = plan["limits"]
    # Parallelism is a capability of an admitted cohort's cold read phase.
    # Every ordinary plan, child and replicated operation has one writer.
    width = 1
    if plan["backend"] == "local" and getattr(adapter, "parallel_verification", False):
        members = plan["spec"].get("members")
        require(type(members) is list, "missing verification cohort")
        width = min(MAX_VERIFIERS, len(members))
    require(limits["concurrency"] <= width, "invalid maintenance limits")
    # Reject a request that cannot fit even its declared inputs before
    # claiming a durable turn. Mutable inputs still need live admission.
    check_limits = getattr(adapter, "check_limits", None)
    if check_limits is not None:
        check_limits(**limits)
    info = adapter.describe()
    require(
        type(info) is dict
        and set(info) == {"scope", "dependencies", "estimated", "prerequisites"}
        and _text(info["scope"])
        and type(info["estimated"]) is dict
        and info["estimated"]
        and all(_text(k) and _number(v, 0) for k, v in info["estimated"].items())
        and all(
            type(info[k]) is list and info[k] and all(map(_text, info[k]))
            for k in ("dependencies", "prerequisites")
        ),
        "invalid maintenance description",
    )
    return dict(
        version=1,
        operation_id=plan["operation_id"],
        operation=plan["operation"],
        backend=plan["backend"],
        plan_sha256=digest(plan),
        limits=deepcopy(limits),
        **deepcopy(info),
    )


def _read(directory, path, secret):
    try:
        fd = os.open(
            path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory
        )
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        file = os.fstat(fd)
        require(
            stat.S_ISREG(file.st_mode)
            and file.st_uid == os.geteuid()
            and file.st_nlink == 1
            and file.st_mode & 0o077 == 0
            and 0 < file.st_size <= MAX_CHECKPOINT,
            "invalid operation checkpoint",
        )
        raw = stream.read(MAX_CHECKPOINT + 1)
        require(
            len(raw) == file.st_size
            and file_generation(file)
            == file_generation(os.fstat(fd))
            == lifecycle._generation(path, directory),
            "operation checkpoint changed",
        )
    saved = json.loads(raw, object_pairs_hook=unique_fields)
    require(
        type(saved) is dict
        and set(saved) == {"state", "tag"}
        and type(saved["state"]) is dict,
        "invalid operation checkpoint",
    )
    tag = saved["tag"]
    require(
        type(tag) is str
        and tag.isascii()
        and hmac.compare_digest(
            tag, hmac.digest(secret, _TAG + _json(saved["state"]), "sha256").hex()
        ),
        "unauthenticated operation checkpoint",
    )
    return saved["state"]


def _progress(state):
    return {k: v for k, v in state["data"].items() if k != _DISPATCH}


def _stopped_rewrap(state):
    return state["plan"]["operation"] == "rewrap" and state["plan"]["backend"] in (
        "raft",
        "quepaxa",
        "hot_standby",
    )


def _intent(state, member, rows=None):
    # The plan fixes the destination name and key identities. Private
    # progress fixes the actual staged name or predecessor and the precise
    # member cut (including earlier sibling receipts). Attempt counts,
    # pauses and error reports may change while this intent is outstanding.
    stopped = _stopped_rewrap(state)
    scope = [
        state["slot"],
        state["plan"]["plan_sha256"],
        "execute" if stopped else state["phase"],
        member,
        state["evidence"],
        _progress(state),
    ]
    if stopped:
        # These writers replace envelopes during execute. Cancellation is
        # read-only but must still reconcile a lost reply from that batch.
        plan = state["plan"]
        maximum = 1 if plan["backend"] == "hot_standby" else 128
        require(
            _number(rows, 1, min(maximum, plan["limits"]["max_rows"])),
            "invalid envelope batch",
        )
        return dict(member=member, rows=rows, binding=digest([*scope, rows]))
    require(rows is None, "unexpected envelope batch")
    return dict(member=member, binding=digest(scope))


def _writer_phase(state):
    plan = state["plan"]
    if _stopped_rewrap(state):
        return state["phase"] == "execute" or (
            state["phase"] == "cancel" and _DISPATCH in state["data"]
        )
    if plan["backend"] in ("raft", "quepaxa", "hot_standby") and plan["operation"] in (
        "migrate",
        "restore",
    ):
        # Replicated table jobs can be submitted only until a matching
        # native job has been durably identified.
        return state["phase"] == "publish" and "job_id" not in state["data"]
    if plan["backend"] in ("raft", "quepaxa"):
        # Arming the native rotation slot is a read-only observation.
        # Only the following submission may leave a pending writer.
        return (
            plan["operation"] == "rotate"
            and state["phase"] == "publish"
            and "source" in state["data"]
            and "cut" not in state["data"]
        )
    return plan["backend"] == "local" and (
        state["phase"] == "publish"
        and state["plan"]["operation"] in ("migrate", "rotate", "rewrap", "restore")
        or state["phase"] == "retire"
        and state["plan"]["operation"] == "retire"
    )


def _validate_receipts(state, recovery_gate):
    # These fields control whether a multi-turn invocation may continue.
    # Validate both newly issued and replayed receipts before interpreting them.
    evidence = state["evidence"]
    gates = _RECOVERY_FIELDS
    for receipt in evidence.values():
        require(
            type(receipt) is dict
            and receipt
            and all(_text(key) for key in receipt)
            and all(type(receipt.get(key, False)) is bool for key in gates),
            "invalid operation receipt",
        )
    if "publish" not in evidence:
        return
    published = evidence["publish"]
    if recovery_gate is not None:
        require(
            published.get(f"requires_{recovery_gate}") is True,
            "missing required recovery gate",
        )
    require(
        all(not evidence["verify"].get(key) or published.get(key) for key in gates)
        and not any(evidence.get("retire", {}).get(key) for key in gates),
        "unresolved recovery requirement",
    )
    if state["plan"]["operation"] == "retire":
        require(
            not published.get("requires_cold_rejoin"),
            "rejoin pending at retirement approval",
        )
    if published.get("requires_stopped_recovery"):
        stopped = state["data"].get("stopped_verified", False)
        require(
            published.get("requires_cold_rejoin")
            and type(stopped) is bool
            and (state["phase"] != "complete" or stopped),
            "invalid stopped recovery progress",
        )


def _validate(state, initial, recovery_gate=None):
    require(
        type(state) is dict
        and state.keys() == initial.keys()
        and state["plan"] == initial["plan"]
        and state["slot"] == initial["slot"],
        "operation plan or checkpoint location changed",
    )
    phase = state["phase"]
    require(
        phase in (*PHASES, "cancel", *TERMINAL)
        and _number(state["revision"], 0)
        and _number(state["attempts"], 0)
        and _number(state["turns"], 0)
        and state["attempts"] >= state["turns"]
        and all(
            type(state[k]) is bool for k in ("paused", "claimed", "publication_started")
        )
        and (
            not state["publication_started"]
            or phase in ("publish", "retire", "complete")
        )
        and (
            state["publication_started"]
            or not (
                phase in ("retire", "complete")
                or phase == "publish"
                and state["claimed"]
            )
        )
        and type(state["data"]) is dict
        and type(state["evidence"]) is dict
        and (state["error"] is None or state["error"] in _ERRORS),
        "invalid operation progress",
    )
    required = {
        "publish": {"verify"},
        "retire": {"verify", "publish"},
        "complete": {"verify", "publish", "retire"},
        "cancelled": {"cancel"},
    }.get(phase, set())
    require(
        set(state["evidence"]) == required,
        "missing recovery or publication evidence",
    )
    _validate_receipts(state, recovery_gate)
    require(
        phase not in TERMINAL
        or not (state["claimed"] or state["paused"] or state["error"]),
        "invalid terminal operation",
    )
    require(
        not state["claimed"] or phase not in ("plan", *TERMINAL),
        "invalid operation claim",
    )
    require(not state["error"] or state["claimed"], "invalid operation error")
    if _DISPATCH in state["data"]:
        intent = state["data"][_DISPATCH]
        require(
            state["claimed"]
            and _writer_phase(state)
            and type(intent) is dict
            and valid_operation_id(intent.get("member"))
            and (
                intent["member"] == state["plan"]["operation_id"]
                or (
                    state["plan"]["backend"] == "local"
                    and type(state["data"].get("states")) is dict
                    and intent["member"] in state["data"]["states"]
                )
            )
            and intent == _intent(state, intent["member"], intent.get("rows")),
            "invalid mutation intent",
        )


def _private_directory(directory):
    info = os.fstat(directory)
    require(
        info.st_uid == os.geteuid() and info.st_mode & 0o077 == 0,
        "expected a private operation directory",
    )


def check_checkpoint_directory(path, directory):
    _private_directory(directory)
    lifecycle._check_directory(path, directory)


@contextmanager
def locked_checkpoint_directory(path, writable):
    """Hold exclusive progress or shared observation on a private directory."""
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        check_checkpoint_directory(path, directory)
        fcntl.flock(
            directory, (fcntl.LOCK_EX if writable else fcntl.LOCK_SH) | fcntl.LOCK_NB
        )
        check_checkpoint_directory(path, directory)
        yield directory
    finally:
        os.close(directory)


# A preview and each accepted turn must leave space to report a failed
# attempt, pause, and retry that same input even as journal counters grow.
_CONTROL_MAXIMUM = dict(
    phase=max((*PHASES, "cancel"), key=len),
    revision=2**63 - 1,
    attempts=2**63 - 1,
    turns=2**63 - 1,
    paused=False,
    claimed=False,
    publication_started=False,
    error=max(_ERRORS, key=len),
)


def _checkpoint_bytes(state, secret):
    encoded = _json(state)
    envelope = _json(
        dict(
            state=state,
            tag=hmac.digest(secret, _TAG + encoded, "sha256").hex(),
        )
    )
    reserve = 0
    if state["phase"] not in TERMINAL:
        controls = {k: state[k] for k in _CONTROL_MAXIMUM}
        reserve = len(_json(_CONTROL_MAXIMUM)) - len(_json(controls))
        # Do not accept a verified cut that cannot record its writer
        # intent. The member ID and the binding are fixed-width hex.
        if _writer_phase(state) and _DISPATCH not in state["data"]:
            marker = {_DISPATCH: dict(member="0" * 32, binding="0" * 64)}
            if _stopped_rewrap(state):
                marker[_DISPATCH]["rows"] = 128
            reserve += len(_json(marker)) - 2 + int(bool(state["data"]))
    require(
        len(envelope) + reserve <= MAX_CHECKPOINT,
        "operation progress exceeds checkpoint budget",
    )
    frozen = json.loads(encoded)
    require(frozen == state, "operation progress is not JSON")
    # A final observer sample may advance the adapter's in-memory floor
    # during the file sync. Commit only the exact cut which was signed.
    return envelope, frozen


class Cursor:
    """Atomic intent and receipt in a single authenticated slot."""

    def __init__(
        self, directory, path, resolve_plan, secret, check_invocation, recovery_gate
    ):
        self.check_invocation = check_invocation
        self.recovery_gate = recovery_gate
        self.directory = directory
        self.path = path
        self.secret = secret
        self.generation = lifecycle._generation(path, directory)
        loaded = _read(directory, path, secret)
        require(
            (loaded is None) == (self.generation is None),
            "operation checkpoint replaced",
        )
        check_invocation()
        self.initial = dict(
            plan=resolve_plan(loaded),
            slot=lifecycle._checkpoint_scope(path, directory),
            phase="plan",
            revision=0,
            attempts=0,
            turns=0,
            claimed=False,
            paused=False,
            publication_started=False,
            data={},
            evidence={},
            error=None,
        )
        self.state = self.initial if loaded is None else loaded
        _validate(self.state, self.initial, self.recovery_gate)
        if loaded is not None:
            os.fsync(directory)
        else:
            # A dry run must reject a plan which cannot fit its first slot.
            _checkpoint_bytes(self.initial, secret)
        self.check()

    def check(self):
        _private_directory(self.directory)
        require(
            self.generation == lifecycle._generation(self.path, self.directory),
            "operation checkpoint changed",
        )

    def save(self, *, before_replace=None, **fields):
        state = dict(self.state, **fields)
        state["revision"] += 1
        _validate(state, self.initial, self.recovery_gate)
        envelope, state = _checkpoint_bytes(state, self.secret)

        # File sync may outlast the deadline or a mounted control generation.
        # Only an error annotation may outlive the turn. It cannot advance
        # progress or authorize another action.
        def admitted():
            if not fields.get("error"):
                self.check_invocation()
            _private_directory(self.directory)

        def replace_current():
            admitted()
            self.check()
            if before_replace is not None:
                # The file sync can span an election or authority change.
                # A failed fence must leave the original claim untouched.
                before_replace()
                admitted()
                self.check()

        self.check()
        initial = self.generation is None
        self.generation = publish_checkpoint_bytes(
            self.directory,
            self.path,
            envelope,
            replace_if=None if initial else replace_current,
            check_current=admitted if initial else None,
        )
        self.check()
        require(
            _read(self.directory, self.path, self.secret) == state,
            "operation progress not durable",
        )
        self.state = state
        # A timeout in the directory sync is a lost reply. The new cursor
        # is authoritative and must not be overwritten with the prior input.
        if not initial:
            admitted()
            self.check()

    def report(self):
        state = self.state
        # Adapter progress may contain paths or recovery probes. Only
        # counters and the adapter's public evidence leave this process.
        public = {k: deepcopy(v) for k, v in state.items() if k not in ("data", "slot")}
        if state["phase"] == "retire" and state["plan"]["operation"] == "retire":
            public["required_approval"] = retirement_approval(state)
        report = dict(
            public,
            checkpoint_sha256=digest(state),
            progress_sha256=digest(_progress(state)),
            progress={
                k: v
                for k, v in state["data"].items()
                if (
                    k in ("rows", "files", "bytes", "members", "batches")
                    and _number(v, 0)
                )
                or (
                    k == "job_id"
                    and state["plan"]["backend"] in ("raft", "quepaxa", "hot_standby")
                    and state["plan"]["operation"] in ("restore", "migrate")
                    and type(v) is str
                    and re.fullmatch("[1-9][0-9]{0,18}", v)
                    and _number(int(v))
                )
            },
            finished=state["phase"] in TERMINAL,
        )
        # Derive the next external requirement solely from durable evidence.
        # No observer, credentials or live topology are needed after a lost
        # response. The adapter still has to prove admission on the next turn.
        gate = None
        if state["phase"] == "retire":
            published = state["evidence"]["publish"]
            if "required_approval" in public:
                gate = "retirement_approval"
            elif published.get("requires_cold_rejoin") is True:
                gate = "cold_rejoin"
                if published.get("requires_stopped_recovery") is True:
                    if state["data"].get("stopped_verified") is True:
                        report["progress"]["stopped_verified"] = True
                    else:
                        gate = "stopped_recovery"
        report["wait_for"] = "resume" if state["paused"] else gate
        return report


class ObservationUnavailable(ValueError):
    """An enrolled observer could not confirm a fresh safety boundary."""


def _error(exc):
    if isinstance(exc, ObservationUnavailable):
        return "observation_unavailable"
    if isinstance(
        exc, (TimeoutError, subprocess.TimeoutExpired, RecoveryDeadlineExceeded)
    ):
        return "deadline"
    if isinstance(exc, InterruptedError):
        return "interrupted"
    if isinstance(exc, BlockingIOError):
        return "busy"
    if isinstance(exc, (ValueError, VerificationError)):
        return "rejected"
    if isinstance(exc, OSError):
        return "io"
    return "adapter"


class OperationFailed(Exception):
    def __init__(self, report):
        self.report = report
        super().__init__(report["error"])


def _dispatch(cursor, adapter, deadline, check_current):
    state = cursor.state
    phase = state["phase"]
    plan = state["plan"]

    def check():
        cursor.check()
        check_current()
        cursor.check()

    # Persist the intent separately from a turn claim and never make it
    # adapter progress. A successful step replaces it with the new cut.
    original = _progress(state)
    prior_dispatch = state["data"].get(_DISPATCH)
    admission_check = None

    def save_dispatch(member, rows):
        check()
        require(_DISPATCH not in cursor.state["data"], "duplicate mutation intent")
        cursor.save(
            data={**original, _DISPATCH: _intent(state, member, rows)},
            before_replace=admission_check,
        )
        check()

    ctx = Context(
        plan["operation_id"],
        phase,
        deadline,
        plan["limits"]["max_rows"],
        plan["limits"]["memory_bytes"],
        plan["limits"]["max_bytes"],
        check,
        deepcopy(state["evidence"]),
        state["claimed"],
        hashlib.sha256(cursor.secret).hexdigest(),
        concurrency=plan["limits"]["concurrency"],
        dispatch_member=prior_dispatch["member"] if prior_dispatch else None,
        dispatch_rows=prior_dispatch.get("rows") if prior_dispatch else None,
        save_dispatch=save_dispatch,
    )

    def accept(step):
        ctx.check()
        require(
            isinstance(step, Step)
            and type(step.data) is dict
            and _DISPATCH not in step.data
            and (step.check_receipt is None or callable(step.check_receipt))
            and type(step.done) is bool,
            "invalid operation step",
        )
        next_phase = phase
        evidence = deepcopy(state["evidence"])
        if step.done:
            next_phase = (
                "cancelled"
                if phase == "cancel"
                else (*PHASES, "complete")[PHASES.index(phase) + 1]
            )
        else:
            require(
                (
                    phase in ("execute", "cancel", "retire")
                    or (
                        phase in ("prepare", "publish")
                        and getattr(adapter, f"incremental_{phase}", False) is True
                    )
                )
                and digest(step.data) != digest(original),
                "operation stalled",
            )
        if step.done and phase in ("verify", "publish", "retire", "cancel"):
            require(
                type(step.evidence) is dict and step.evidence,
                "missing operation evidence",
            )
            evidence[phase] = step.evidence
        else:
            require(step.evidence is None, "premature operation evidence")
        # The stopped-store inspection and the cold restart are distinct
        # admissions. Neither publication nor a single final turn proves both.
        if evidence.get("publish", {}).get("requires_stopped_recovery"):
            if phase == "publish":
                require(
                    not step.data.get("stopped_verified"), "premature stopped recovery"
                )
            elif phase == "retire" and step.done:
                require(
                    original.get("stopped_verified") is True, "missing stopped recovery"
                )

        def check_receipt():
            # A final inventory scan may block. Keep the live admission
            # fence last, including when the inventory check succeeds.
            if step.check_receipt is not None:
                step.check_receipt()
            if admission_check is not None:
                admission_check()

        ctx.check()
        fence = check_receipt if step.check_receipt is not None else admission_check
        cursor.save(
            before_replace=fence,
            phase=next_phase,
            data=step.data,
            claimed=False,
            evidence=evidence,
            turns=state["turns"] + 1,
        )

    try:
        # The claim itself can become durable just as the invocation ends.
        # Keep the first publication intent even if no adapter call followed.
        cursor.save(
            claimed=True,
            attempts=state["attempts"] + 1,
            error=None,
            publication_started=state["publication_started"] or phase == "publish",
        )
        ctx.check()
        # Replicated adapters acquire a fresh backend-owned fence on every
        # attempt. No leadership, learner or promotion authority is persisted.
        run = getattr(adapter, phase)
        data = deepcopy(original)
        # Local inventory reconciliation also holds a per-turn evidence
        # lease. A replicated adapter must always implement admission.
        if plan["backend"] == "local" and not hasattr(adapter, "admit"):
            accept(run(ctx, data))
        else:
            with adapter.admit(ctx, data) as guard:

                def check_admission():
                    check()
                    guard.check()

                guarded = replace(ctx, check_current=check_admission)
                admission_check = guarded.check
                guarded.check()
                step = run(guarded, data)
                guarded.check()
                # Keep the live fence and any stopped-store lease through
                # replacement of the claim by the authenticated receipt.
                accept(step)
                # Only guards that support a post-admission check opt in.
                # The controller still holds the authenticated slot lock.
                return getattr(guard, "check_output", None)
    except Exception as exc:
        # Retain the exact input even after a committed, unacknowledged turn.
        cursor.check()
        # A pre-replacement failure must never annotate an older retry's
        # claim. Only a new, verified claim belongs to this attempt.
        if cursor.state["claimed"] and cursor.state["attempts"] > state["attempts"]:
            failure = "deadline" if time.monotonic() >= deadline else _error(exc)
            cursor.save(error=failure)
            raise OperationFailed(cursor.report()) from exc
        raise


def run(
    plan,
    checkpoint,
    *,
    operator_secret,
    adapter=None,
    adapter_factory=None,
    recovery_gate=None,
    action="advance",
    deadline=None,
    expected=None,
    check_current=lambda: None,
    approval=None,
    prepare_report=None,
):
    """Inspect or advance at most one turn under a bounded invocation budget."""
    require(action in ACTIONS, "invalid operation action")
    require(
        recovery_gate is None or recovery_gate in _RECOVERY_GATES,
        "invalid recovery gate",
    )
    require(
        type(operator_secret) is bytes and len(operator_secret) == 32,
        "invalid operation secret",
    )
    if deadline is None:
        deadline = time.monotonic() + 60
        if parent := operation_control.current():
            deadline = min(deadline, parent.deadline)
    require(
        type(deadline) in (int, float) and math.isfinite(deadline), "invalid deadline"
    )
    lifecycle.check_deadline(deadline)
    require(
        (adapter is None) != (adapter_factory is None), "expected one operation adapter"
    )
    request = deepcopy(plan)
    path = Path(checkpoint)
    require(
        type(request) is dict
        and valid_operation_id(request.get("operation_id"))
        and path.name == request["operation_id"] + ".json",
        "checkpoint must use the operation ID",
    )
    validate_plan(request)

    def resolve_plan(saved):
        nonlocal adapter
        if adapter is None:
            if saved is not None and (
                (
                    action in ("status", "pause", "resume")
                    and saved.get("phase") not in TERMINAL
                )
                or (
                    saved.get("phase") == "cancelled"
                    and action in ("status", "advance", "cancel")
                )
            ):
                # An observer or mount can disappear between turns or after
                # cleanup. The authenticated slot can serve journal controls
                # and replay a final cancellation without any adapter work.
                approved = saved.get("plan")
                require(
                    type(approved) is dict
                    and approved.get("plan_sha256") == digest(request)
                    and all(
                        approved.get(k) == request[k]
                        for k in (
                            "version",
                            "operation_id",
                            "operation",
                            "backend",
                            "limits",
                        )
                    ),
                    "operation plan changed",
                )
                return approved
            # New slots, completed recovery evidence and any remaining work
            # require the current adapter and its full admission checks.
            adapter = adapter_factory()
        description = describe(request, adapter)
        # An observer gets no authority to write the controller journal,
        # even if one key was mounted under two different paths.
        require(
            hashlib.sha256(operator_secret).hexdigest()
            not in getattr(adapter, "authority_fingerprints", ()),
            "controller and operation authorities must use independent secrets",
        )
        return description

    def check_invocation():
        lifecycle.check_deadline(deadline)
        check_current()
        lifecycle.check_deadline(deadline)

    with (
        operation_control.admitted(deadline, request["limits"]),
        locked_checkpoint_directory(
            path, action not in ("plan", "status")
        ) as directory,
    ):
        cursor = Cursor(
            directory,
            path,
            resolve_plan,
            operator_secret,
            check_invocation,
            recovery_gate,
        )
        state = cursor.state
        plan = state["plan"]
        phase = state["phase"]
        check_invocation()
        cursor.check()
        require(
            expected is None or expected == digest(state),
            "operation changed since preview",
        )
        check_output = None

        def finish():
            report = cursor.report()
            # A direct caller receives the report itself. Only an encoder
            # skipping an intermediate turn may defer the output fence.
            # Failure after assembly is a lost reply to the durable turn.
            if prepare_report is None or prepare_report(report):
                if check_output is not None:
                    check_output()
                check_invocation()
                cursor.check()
            return report

        if phase == "complete" and action in ("status", "plan", "advance"):
            # A successful audit records a historical fact. It cannot extend
            # the lifetime of a retirement decision or its external inputs.
            revalidate = getattr(adapter, "check_completed", None)
            if revalidate is not None:

                def current():
                    cursor.check()
                    check_invocation()
                    cursor.check()

                current()
                check_output = revalidate(cursor.report(), deadline, current)
                current()
        if action in ("status", "plan"):
            return finish()
        if phase in TERMINAL:
            require(
                action == "advance" or (action == "cancel" and phase == "cancelled"),
                "operation already finished",
            )
            return finish()
        if action in ("pause", "resume"):
            paused = action == "pause"
            if state["paused"] != paused:
                cursor.save(paused=paused)
            return finish()
        if action == "cancel":
            require(
                not state["publication_started"]
                and getattr(adapter, "can_cancel", lambda _: True)(
                    deepcopy(state["data"])
                )
                is True,
                "publication already authorized",
            )
            if phase != "cancel":
                cursor.save(
                    phase="cancel",
                    paused=False,
                    # Preserve a stopped writer's original dispatch authority
                    # until its read-only cancellation receipt is durable.
                    claimed=_DISPATCH in state["data"],
                    error=None,
                    evidence={},
                )
            elif state["paused"]:
                # The same cancellation may have already committed its
                # native cleanup. Unpausing must not erase that claim.
                cursor.save(paused=False)
        else:
            require(not state["paused"], "operation paused")
            if phase == "plan":
                cursor.save(phase="validate")
            if phase == "retire" and plan["operation"] == "retire":
                # Approval is stable across a lost unlink reply, distinct
                # from a single attempt's mutable checkpoint digest.
                require(
                    approval == retirement_approval(state),
                    "retirement approval required",
                )
        check_output = _dispatch(cursor, adapter, deadline, check_current)
        cursor.check()
        return finish()


def retirement_approval(state):
    return digest(
        [
            state["plan"]["plan_sha256"],
            state["slot"],
            state["evidence"]["verify"],
            state["evidence"]["publish"],
        ]
    )
