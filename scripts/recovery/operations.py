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
import time
from collections.abc import Callable
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path

from . import lifecycle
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
GATES = ("resume", "retirement_approval", "stopped_recovery", "cold_rejoin")
ACTIONS = ("plan", "status", "advance", "pause", "resume", "cancel")
KINDS = ("migrate", "rotate", "rewrap", "recover", "restore", "reconcile", "retire")
BACKENDS = ("local", "raft", "quepaxa", "hot_standby")
MAX_CHECKPOINT = 256 * 1024
MAX_VERIFIERS = 8
_TAG = b"antfly/encryption/operation/v1\0"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _number(value, minimum=1, maximum=2**63 - 1):
    return type(value) is int and minimum <= value <= maximum


def _text(value):
    return isinstance(value, str) and 0 < len(value) <= 1024 and value.isprintable()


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

    def check(self):
        lifecycle.check_deadline(self.deadline)
        self.check_current()
        lifecycle.check_deadline(self.deadline)


def describe(plan, adapter):
    require(
        type(plan) is dict
        and set(plan)
        == {"version", "operation_id", "operation", "backend", "limits", "spec"}
        and _number(plan["version"], 1, 1)
        and _text(plan["operation_id"])
        and re.fullmatch("[0-9a-f]{32}", plan["operation_id"])
        and int(plan["operation_id"], 16) != 0
        and plan["operation"] in KINDS
        and plan["backend"] in BACKENDS
        and type(plan["spec"]) is dict,
        "invalid maintenance plan",
    )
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
    require(
        type(limits) is dict
        and set(limits) == {"max_rows", "memory_bytes", "max_bytes", "concurrency"}
        and _number(limits["max_rows"], 1, 256)
        and _number(limits["memory_bytes"], 4 * 1024**2, 1 << 50)
        and _number(limits["max_bytes"])
        and _number(limits["concurrency"], 1, width),
        "invalid maintenance limits",
    )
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


def _validate(state, initial):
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
        and (
            state["error"] is None
            or state["error"]
            in (
                "deadline",
                "interrupted",
                "busy",
                "rejected",
                "io",
                "adapter",
                "observation_unavailable",
            )
        ),
        "invalid operation progress",
    )
    required = {
        "publish": {"verify"},
        "retire": {"verify", "publish"},
        "complete": {"verify", "publish", "retire"},
        "cancelled": {"cancel"},
    }.get(phase, set())
    require(
        set(state["evidence"]) == required
        and all(type(v) is dict and v for v in state["evidence"].values()),
        "missing recovery or publication evidence",
    )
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


def _private_directory(directory):
    info = os.fstat(directory)
    require(
        info.st_uid == os.geteuid() and info.st_mode & 0o077 == 0,
        "expected a private operation directory",
    )


@contextmanager
def _locked(path, writable):
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _private_directory(directory)
        fcntl.flock(
            directory, (fcntl.LOCK_EX if writable else fcntl.LOCK_SH) | fcntl.LOCK_NB
        )
        lifecycle._check_directory(path, directory)
        yield directory
    finally:
        os.close(directory)


class Cursor:
    """Atomic intent and receipt in a single authenticated slot."""

    def __init__(self, directory, path, plan, secret, check_invocation):
        self.check_invocation = check_invocation
        self.directory = directory
        self.path = path
        self.secret = secret
        self.initial = dict(
            plan=plan,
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
        self.generation = lifecycle._generation(path, directory)
        loaded = _read(directory, path, secret)
        require(
            (loaded is None) == (self.generation is None),
            "operation checkpoint replaced",
        )
        self.state = self.initial if loaded is None else loaded
        _validate(self.state, self.initial)
        if loaded is not None:
            os.fsync(directory)
        self.check()

    def check(self):
        _private_directory(self.directory)
        require(
            self.generation == lifecycle._generation(self.path, self.directory),
            "operation checkpoint changed",
        )

    def save(self, **fields):
        state = dict(self.state, **fields)
        state["revision"] += 1
        _validate(state, self.initial)
        encoded = _json(state)
        envelope = _json(
            dict(
                state=state,
                tag=hmac.digest(self.secret, _TAG + encoded, "sha256").hex(),
            )
        )
        require(
            len(envelope) <= MAX_CHECKPOINT,
            "operation progress exceeds checkpoint budget",
        )
        require(json.loads(encoded) == state, "operation progress is not JSON")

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
            progress_sha256=digest(state["data"]),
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
    if isinstance(exc, (TimeoutError, RecoveryDeadlineExceeded)):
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
    # Publication may span multiple independently durable stores. The
    # point of no return is the first intent, including lost replies.
    cursor.save(
        claimed=True,
        attempts=state["attempts"] + 1,
        error=None,
        publication_started=state["publication_started"] or phase == "publish",
    )

    def check():
        cursor.check()
        check_current()
        cursor.check()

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
    )
    try:
        ctx.check()
        # Replicated adapters acquire a fresh backend-owned fence on every
        # attempt. No leadership, learner or promotion authority is persisted.
        run = getattr(adapter, phase)
        data = deepcopy(state["data"])
        # Local inventory reconciliation also holds a per-turn evidence
        # lease. A replicated adapter must always implement admission.
        if plan["backend"] == "local" and not hasattr(adapter, "admit"):
            step = run(ctx, data)
        else:
            with adapter.admit(ctx, data) as guard:

                def check_admission():
                    check()
                    guard.check()

                guarded = replace(ctx, check_current=check_admission)
                guarded.check()
                step = run(guarded, data)
                guarded.check()
        ctx.check()
        require(
            isinstance(step, Step)
            and type(step.data) is dict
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
                and digest(step.data) != digest(state["data"]),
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
        ctx.check()
        cursor.save(
            phase=next_phase,
            data=step.data,
            claimed=False,
            evidence=evidence,
            turns=state["turns"] + 1,
        )
    except Exception as exc:
        # Retain the exact input even after a committed, unacknowledged turn.
        cursor.check()
        if cursor.state["claimed"]:
            failure = "deadline" if time.monotonic() >= deadline else _error(exc)
            cursor.save(error=failure)
            raise OperationFailed(cursor.report()) from exc
        raise


def run(
    plan,
    checkpoint,
    *,
    operator_secret,
    adapter,
    action="advance",
    deadline=None,
    expected=None,
    check_current=lambda: None,
    approval=None,
):
    """Inspect or advance at most one turn under a bounded invocation budget."""
    require(action in ACTIONS, "invalid operation action")
    require(
        type(operator_secret) is bytes and len(operator_secret) == 32,
        "invalid operation secret",
    )
    if deadline is None:
        deadline = time.monotonic() + 60
    require(
        type(deadline) in (int, float) and math.isfinite(deadline), "invalid deadline"
    )
    lifecycle.check_deadline(deadline)
    plan = describe(deepcopy(plan), adapter)
    # An observer gets no authority to write the controller journal, even
    # if one key was mounted under two different paths.
    require(
        hashlib.sha256(operator_secret).hexdigest()
        not in getattr(adapter, "authority_fingerprints", ()),
        "controller and operation authorities must use independent secrets",
    )
    path = Path(checkpoint)
    require(
        path.name == plan["operation_id"] + ".json",
        "checkpoint must use the operation ID",
    )

    def check_invocation():
        lifecycle.check_deadline(deadline)
        check_current()
        lifecycle.check_deadline(deadline)

    with _locked(path, action not in ("plan", "status")) as directory:
        cursor = Cursor(directory, path, plan, operator_secret, check_invocation)
        state = cursor.state
        phase = state["phase"]
        check_invocation()
        cursor.check()
        require(
            expected is None or expected == digest(state),
            "operation changed since preview",
        )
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
                revalidate(cursor.report(), deadline, current)
                current()
        if action in ("status", "plan"):
            return cursor.report()
        if phase in TERMINAL:
            require(
                action == "advance" or (action == "cancel" and phase == "cancelled"),
                "operation already finished",
            )
            return cursor.report()
        if action in ("pause", "resume"):
            paused = action == "pause"
            if state["paused"] != paused:
                cursor.save(paused=paused)
            return cursor.report()
        if action == "cancel":
            require(
                not state["publication_started"]
                and getattr(adapter, "can_cancel", lambda _: True)(
                    deepcopy(state["data"])
                )
                is True,
                "publication already authorized",
            )
            if phase != "cancel" or state["paused"]:
                cursor.save(
                    phase="cancel", paused=False, claimed=False, error=None, evidence={}
                )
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
        _dispatch(cursor, adapter, deadline, check_current)
        cursor.check()
        return cursor.report()


def retirement_approval(state):
    return digest(
        [
            state["plan"]["plan_sha256"],
            state["slot"],
            state["evidence"]["verify"],
            state["evidence"]["publish"],
        ]
    )
