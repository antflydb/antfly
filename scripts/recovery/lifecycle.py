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

"""Advance one managed table operation on a configured embedded Database.

Pass the same JSON plan, private checkpoint path and operator secret on each
call. Use one path per operation. A migration copies a single closed source
with the native resumable cursor, then publishes on a separate call. To cancel
an interrupted, unverified import, supply cancel=True and the copy_file_id
returned by pending_plaintext_migrations. Cleanup never opens the source.
Rotation advances one native page. Rewrap changes one wrapper under an exact pair
of envelope digests and active inventory version from inspect. File rewrap
leaves a retained predecessor and supports pre-publication cancellation.
Recovery authenticates one predecessor. A verified retirement admits either
explicit reclaim=True or a terminal cancel=True before any reclaim intent.
Cancelled receipts retain and reauthenticate the predecessor. Reclaim only
removes that local file. Fleet and archive key retirement are separate.
"""

import argparse
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import stat
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path

from . import operation_control
from .authority import open_pinned, pin_file
from .generations import current_generations
from .key_dependency import (
    confirm_active_dependencies,
    managed_descriptors,
    valid_name,
    valid_nonempty_pin,
)
from .evidence import (
    canonical_json_sha256,
    file_generation,
    unique_fields,
    publish_checkpoint_bytes,
    remaining_seconds,
)

MAX_CHECKPOINT_BYTES = 4096

_FIELDS = {
    "migrate": {"schema", "source", "source_sha256"},
    "rotate": {
        "operation_id",
        "expected_file_id",
        "file_key_id",
        "field_key_id",
        "max_rows",
    },
    "rewrap": {
        "expected_file_id",
        "version",
        "scope",
        "key_id",
        "file_envelope_sha256",
        "field_envelope_sha256",
    },
    "recover": {"expected_file_id", "version", "envelope_sha256"},
    "retire": {"expected_file_id", "version", "envelope_sha256"},
}


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def add_timeout_argument(parser):
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=argparse.SUPPRESS,
        help=(
            "optional time budget for this invocation, including preflight and "
            "cold verification. Checked at safe boundaries. An in-flight SDK "
            "call may finish after expiry. Resume from the same checkpoint"
        ),
    )


def operation_deadline(args):
    """A retry gets a fresh clock, never a new plan or a new checkpoint."""
    timeout = getattr(args, "timeout_seconds", None)
    if timeout is None:
        return None
    _require(math.isfinite(timeout) and timeout > 0, "invalid lifecycle timeout")
    return time.monotonic() + timeout


def _effective_deadline(deadline):
    operation_control.check_interrupted()
    budget = operation_control.current()
    return deadline if budget is None else budget.limit("deadline", deadline)


def remaining_timeout_ms(deadline):
    """Use the current share of an absolute deadline at native dispatch."""
    remaining = remaining_seconds(_effective_deadline(deadline))
    return math.ceil(min(remaining * 1000, (1 << 32) - 1))


def _native_timeout(deadline):
    """Recompute at each dispatch. A retry never extends an in-flight turn."""
    if deadline is None and operation_control.current() is None:
        return {}
    return {"timeout_ms": remaining_timeout_ms(deadline)}


def check_plan_limits(plan, budget):
    if budget is not None and plan["operation"] == "rotate":
        _require(plan["max_rows"] <= budget.max_rows, "rotation exceeds row limit")


def managed_cold_bytes(pin, plan):
    """Count each protected generation opened for this recovery cut once."""
    operation = plan["operation"]
    file_rewrap = operation == "rewrap" and plan["scope"] == "file"
    files = set()
    if pin.stage is not None:
        files.update(pin.stage[2][1:])
    if pin.active is not None:
        files.add(pin.active[1])
    # A file rewrap opens both the source and a private rewrapped copy.
    # Reserve one source length for the copy until its size is known.
    if file_rewrap or operation in ("recover", "retire"):
        if pin.predecessor is not None:
            files.add(pin.predecessor[1])
        elif file_rewrap and pin.active is not None and pin.active[1] is not None:
            return 2 * pin.active[1][2]
    files.discard(None)
    return sum(generation[2] for generation in files) if files else None


def _check_writable_size(table, secret, store, budget):
    """Preflight the SDK-selected active generation before shifting a writer fence."""
    inventory = table.file_inventory(operator_secret=secret)
    current = [
        item for item in inventory["file_generations"] if item["role"] == "active"
    ]
    _require(
        len(current) == 1
        and current[0]["presence"] == "file"
        and store.generation_size(inventory["table_id"], current[0]["version"])
        <= budget.max_bytes,
        "managed source exceeds byte limit",
    )


def check_source_size(pins, budget):
    _require(
        0 < pins[-1][1][2] <= budget.max_bytes, "migration source exceeds byte limit"
    )


def copy_limits(deadline, memory_bytes):
    """Charge only the time and pending ciphertext available at dispatch."""
    if budget := operation_control.current():
        memory_bytes = budget.limit("memory_bytes", memory_bytes)
    return dict(
        timeout_ms=remaining_timeout_ms(deadline),
        max_batch_bytes=min(2 << 20, memory_bytes // 4),
    )


def check_deadline(deadline):
    deadline = _effective_deadline(deadline)
    if deadline is not None:
        _require(math.isfinite(deadline), "invalid lifecycle deadline")
        remaining_seconds(deadline)


def _hex(value, size):
    _require(
        isinstance(value, str) and re.fullmatch("[0-9a-f]{%d}" % size, value),
        "invalid identifier or digest",
    )
    return value


def _validate(plan):
    _require(
        isinstance(plan, dict) and isinstance(plan.get("operation"), str),
        "invalid lifecycle plan",
    )
    kind = plan["operation"]
    _require(
        kind in _FIELDS and set(plan) == _FIELDS[kind] | {"operation", "table"},
        "invalid lifecycle plan",
    )
    # Every operation opens a named managed table. Reject targets the
    # catalog cannot own before approving a fleet or pinning a checkpoint.
    _require(
        valid_name(plan["table"]) and plan["table"] != "default",
        "invalid lifecycle table",
    )
    for field in (
        "expected_file_id",
        "operation_id",
        "version",
        "source_sha256",
        "file_envelope_sha256",
        "field_envelope_sha256",
        "envelope_sha256",
    ):
        if field in plan and not (field == "version" and plan[field] is None):
            _hex(plan[field], 64 if field.endswith("_sha256") else 32)
    if kind in ("recover", "retire"):
        # Null denotes the unsuffixed file. Native decodeGenerationVersion
        # rejects the reserved all-zero suffix, even for the original file.
        _require(plan["version"] != "00" * 16, "invalid predecessor version")
        _require(
            plan["expected_file_id"] != "00" * 16
            and valid_nonempty_pin(plan["envelope_sha256"]),
            "invalid predecessor identity or envelope digest",
        )
    if kind == "rewrap":
        _require(
            plan["scope"] in ("file", "field")
            and valid_name(plan["key_id"])
            and plan["expected_file_id"] != "00" * 16
            and plan["version"] != "00" * 16
            and valid_nonempty_pin(plan["file_envelope_sha256"])
            and valid_nonempty_pin(plan["field_envelope_sha256"]),
            "invalid rewrap plan",
        )
    if kind == "rotate":
        # Match field_rekey.advance before a fleet pins its plan or changes
        # any earlier member. Correcting an invalid ID changes the plan hash.
        _require(
            plan["operation_id"] != "00" * 16
            and plan["expected_file_id"] != "00" * 16
            and valid_name(plan["file_key_id"])
            and valid_name(plan["field_key_id"]),
            "invalid rotation identity or wrapping key",
        )
        _require(
            type(plan["max_rows"]) is int and 1 <= plan["max_rows"] <= 128,
            "invalid batch size",
        )
    if kind == "migrate":
        _require(
            isinstance(plan["source"], str)
            and plan["source"].strip()
            and "\x00" not in plan["source"]
            and valid_nonempty_pin(plan["source_sha256"]),
            "invalid migration target or source",
        )
        _require(
            isinstance(plan["schema"], dict) and plan["schema"],
            "missing migration schema",
        )
    return kind


def _tag(state, secret):
    message = b"antfly/managed-lifecycle/v1/" + canonical_json_sha256(state).encode()
    return hmac.new(secret, message, hashlib.sha256).hexdigest()


def _check_directory(path, directory):
    if not os.path.samestat(os.fstat(directory), path.parent.stat()):
        raise ValueError("lifecycle checkpoint directory changed")


def _private_checkpoint(fd):
    info = os.fstat(fd)
    _require(
        stat.S_ISREG(info.st_mode)
        and info.st_mode & 0o077 == 0
        and info.st_nlink == 1
        and info.st_uid == os.geteuid()
        and info.st_size <= MAX_CHECKPOINT_BYTES,
        "invalid lifecycle checkpoint",
    )
    return info


def _require_stage_identity(table_id, stage_id):
    # Default and exhausted catalog IDs cannot name a protected import.
    _require(
        type(table_id) is int and 2 <= table_id < 2**64 - 1,
        "invalid migration table ID",
    )
    _require(
        isinstance(stage_id, str) and re.fullmatch("[0-9a-f]{32}", stage_id),
        "missing or invalid migration stage ID",
    )


def _validate_member(state, initial):
    """Only accept states the member's operation can durably publish."""
    kind = initial["operation"]
    phase = state.get("phase")
    extras = set(state) - set(initial)
    # completed_retirement reads portable inventory evidence without granting
    # a continuation. Every mutable caller supplies its own location below.
    if kind == "retire" and "checkpoint_location_sha256" not in initial:
        _hex(state.get("checkpoint_location_sha256"), 64)
        extras.remove("checkpoint_location_sha256")
    if "fleet_sha256" in initial:
        _require(
            state.get("fleet_sha256") == initial["fleet_sha256"],
            "lifecycle member requires its original fleet",
        )
    if "fleet_sha256" in state:
        _hex(state["fleet_sha256"], 64)
        extras.discard("fleet_sha256")
    if phase in ("verified", "reclaiming", "complete") or (
        phase == "cancelled" and kind != "migrate"
    ):
        _hex(state.get("active_dependencies_sha256"), 64)
        extras.remove("active_dependencies_sha256")
    valid = phase == "planned" and not extras
    if kind == "migrate" and phase == "copying":
        _require_stage_identity(state.get("table_id"), state.get("stage_id"))
        valid = (
            extras == {"file_id", "table_id", "stage_id", "rows"}
            and state["file_id"] != "00" * 16
        )
    elif kind == "migrate" and phase in ("staged", "complete"):
        _require_stage_identity(state.get("table_id"), state.get("stage_id"))
        valid = (
            extras == {"file_id", "table_id", "stage_id", "rows", "staged_file_sha256"}
            and state["file_id"] != "00" * 16
            and valid_nonempty_pin(state["staged_file_sha256"])
        )
    elif kind == "migrate" and phase in ("cancelling", "cancelled"):
        # There is no active table or dependency receipt on cancellation.
        if state.get("standalone_import") is True and "rows" not in extras:
            extras.remove("standalone_import")
        if extras in (
            {"file_id", "table_id", "stage_id"},
            {"file_id", "table_id", "stage_id", "rows"},
        ):
            _require_stage_identity(state["table_id"], state["stage_id"])
            valid = state["file_id"] != "00" * 16
    elif kind == "rotate":
        if phase in ("copying", "staged", "complete"):
            valid = extras == {"file_id", "rows"}
        elif phase == "cancelling":
            valid = extras in (set(), {"file_id"}, {"rows", "file_id"})
        elif phase == "cancelled":
            valid = extras in ({"cancelled_version"}, {"cancelled_version", "rows"})
            if state.get("cancelled_version") is None:
                valid = valid and "rows" not in extras
            else:
                _hex(state["cancelled_version"], 32)
    elif kind == "rewrap" and (
        phase == "staged" or phase == "complete" and "successor" in extras
    ):
        successor = state.get("successor")
        valid = (
            extras == {"successor"}
            and isinstance(successor, dict)
            and set(successor) == {"version", "file_envelope_sha256"}
            and _hex(successor["version"], 32) != "00" * 16
            and valid_nonempty_pin(successor["file_envelope_sha256"])
        )
    elif kind == "rewrap" and phase in ("complete", "cancelling", "cancelled"):
        valid = not extras
        if phase != "complete" and extras == {"rewrap_version", "rewrap_presence"}:
            valid = _hex(state["rewrap_version"], 32) != "00" * 16 and state[
                "rewrap_presence"
            ] in ("file", "missing")
    elif kind == "recover" and phase == "complete":
        valid = not extras
    elif kind == "retire" and phase in (
        "verified",
        "reclaiming",
        "complete",
        "cancelled",
    ):
        valid = not extras
    _require(valid and set(initial) <= set(state), "invalid lifecycle checkpoint phase")
    if "file_id" in extras:
        _hex(state["file_id"], 32)
    if "rows" in extras:
        minimum = int(
            kind in ("migrate", "rotate") and phase not in ("staged", "complete")
        )
        _require(
            type(state["rows"]) is int and minimum <= state["rows"] < 2**64,
            "invalid lifecycle checkpoint rows",
        )


def confirmed_members(progress, count):
    """Return the acknowledged prefix independently of the reclaim cursor."""
    if progress["phase"] in {
        "verified",
        "reclaiming",
        "cancelling",
        "confirming",
        "complete",
    }:
        return count
    return progress["cursor"] + int(
        progress["phase"] == "cancelled" and progress.get("cancelled_member", False)
    )


def _validate_fleet(progress, initial, kind, count):
    """Validate the authenticated cursor before any indexing or native work."""
    if progress == initial and type(progress.get("cursor")) is int:
        return
    phase = progress.get("phase")
    cursor = progress.get("cursor")
    pending = progress.get("pending")
    if type(cursor) is not int or not 0 <= cursor <= count or type(pending) is not bool:
        raise ValueError("invalid fleet checkpoint cursor")
    fields = set(initial) | {"pending"}
    if pending:
        fields.update(("pending_rows", "pending_file_id"))
        rows = progress.get("pending_rows")
        if (
            phase != "running"
            or kind not in ("migrate", "rotate")
            or type(rows) is not int
            or not int(kind == "rotate") <= rows < 2**64
        ):
            raise ValueError("invalid pending fleet checkpoint")
        _hex(progress.get("pending_file_id"), 32)
        if kind == "migrate":
            copying = progress.get("pending_copying") is True
            fields.update(
                (
                    "pending_copying" if copying else "pending_file_sha256",
                    "pending_table_id",
                    "pending_stage_id",
                )
            )
            _require_stage_identity(
                progress.get("pending_table_id"), progress.get("pending_stage_id")
            )
            _require(
                progress["pending_file_id"] != "00" * 16
                and (
                    rows > 0
                    if copying
                    else valid_nonempty_pin(progress.get("pending_file_sha256"))
                ),
                "invalid pending migration file",
            )
    if phase == "cancelled" and kind == "retire":
        # Every member entered retirement with a verified predecessor.
        # A terminal stop has no untouched suffix or partial copy.
        valid = cursor == count
    elif phase == "cancelled":
        fields.add("cancelled_member")
        # A stopped fleet may leave the entire suffix untouched. A pending
        # migration already has a verified copy and cannot make this transition.
        valid = (
            kind in ("migrate", "rotate", "rewrap")
            and cursor < count
            and type(progress.get("cancelled_member")) is bool
        )
    elif phase == "running":
        valid = cursor < count and (cursor > 0 or pending)
    elif phase in ("verifying", "complete"):
        valid = cursor == count
    elif phase == "verified":
        valid = kind == "retire" and cursor == 0
    elif phase in ("reclaiming", "cancelling"):
        valid = kind == "retire" and cursor < count
    elif phase == "confirming":
        valid = kind == "retire" and cursor == count
    else:
        valid = False
    if valid and confirmed_members(progress, count):
        fields.add("receipts_sha256")
        _require(
            isinstance(progress.get("receipts_sha256"), str)
            and re.fullmatch("[0-9a-f]{64}", progress["receipts_sha256"]),
            "invalid fleet checkpoint receipt digest",
        )
    if not valid or set(progress) != fields:
        raise ValueError("invalid fleet checkpoint phase")


def _validate_checkpoint(state, initial):
    """Apply the same binding and shape checks before publication and on resume."""
    _require(
        state.get("plan_sha256") == initial["plan_sha256"], "lifecycle plan changed"
    )
    _require(state.get("store") == initial.get("store"), "lifecycle store changed")
    if "checkpoint_location_sha256" in initial:
        _require(
            state.get("checkpoint_location_sha256")
            == initial["checkpoint_location_sha256"],
            "lifecycle checkpoint location changed",
        )
    _require(
        type(state.get("version")) is int
        and state["version"] == initial["version"]
        and state.get("operation") == initial["operation"],
        "invalid lifecycle checkpoint version or operation",
    )
    if initial["operation"] != "fleet":
        _validate_member(state, initial)


_TRANSITIONS = {
    "fleet": {
        "planned": {"planned", "running", "verifying", "cancelled"},
        "running": {"running", "verifying", "cancelled"},
        "verifying": {"verified", "complete"},
        "verified": {"reclaiming", "cancelling"},
        "cancelling": {"cancelling", "cancelled"},
        "reclaiming": {"reclaiming", "confirming"},
        "confirming": {"complete"},
    },
    "migrate": {
        "planned": {"planned", "copying", "staged", "cancelling"},
        "copying": {"copying", "staged", "cancelling"},
        "staged": {"complete"},
        "cancelling": {"cancelled"},
    },
    "rotate": {
        "planned": {"planned", "copying", "staged", "cancelling"},
        "copying": {"copying", "staged", "cancelling"},
        "staged": {"complete"},
        "cancelling": {"cancelled"},
    },
    "rewrap": {
        "planned": {"planned", "staged", "cancelling", "complete"},
        "staged": {"complete"},
        "cancelling": {"cancelled"},
    },
    "recover": {"planned": {"planned", "complete"}},
    "retire": {
        "planned": {"planned", "verified"},
        "verified": {"reclaiming", "cancelled"},
        "reclaiming": {"complete"},
    },
}


def _validate_transition(previous, progress):
    """Preserve the last resumable cursor on stale or contradictory progress."""
    phase, target = previous["phase"], progress["phase"]
    allowed = _TRANSITIONS[previous["operation"]].get(phase, ())
    _require(target in allowed, "invalid lifecycle checkpoint transition")
    if previous["operation"] == "fleet":
        # Only a completed verification can rewind for reclaim.
        expected = previous["cursor"]
        if target == "verified":
            expected = 0
        elif (
            target in {"running", "verifying"} and not progress.get("pending")
        ) or phase in {"reclaiming", "cancelling"}:
            expected += 1
        _require(
            type(progress.get("cursor")) is int and progress["cursor"] == expected,
            "invalid fleet checkpoint advancement",
        )
        if previous.get("pending") and target == "cancelled":
            # An acknowledged copy cannot become an untouched suffix on retry.
            _require(
                "pending_file_sha256" not in previous and progress["cancelled_member"],
                "missing pending fleet member cancellation",
            )
        if previous.get("pending") and progress.get("pending"):
            _require(
                "pending_file_sha256" not in previous
                and progress["pending_file_id"] == previous["pending_file_id"]
                and all(
                    progress.get(k) == previous.get(k)
                    for k in ("pending_table_id", "pending_stage_id")
                )
                and (
                    progress["pending_rows"] > previous["pending_rows"]
                    or previous.get("pending_copying") is True
                    and "pending_file_sha256" in progress
                    and progress["pending_rows"] == previous["pending_rows"]
                ),
                "fleet copy did not advance",
            )
        return
    if "active_dependencies_sha256" in previous:
        _require(
            progress.get("active_dependencies_sha256")
            == previous["active_dependencies_sha256"],
            "active dependencies changed during transition",
        )
    _require(
        progress.get("fleet_sha256") == previous.get("fleet_sha256"),
        "lifecycle fleet changed during transition",
    )
    if previous["operation"] == "migrate" and phase == "staged":
        _require(
            all(
                previous[k] == progress[k]
                for k in ("file_id", "table_id", "stage_id", "staged_file_sha256")
            ),
            "staged file changed",
        )
    if previous["operation"] == "migrate" and phase in ("copying", "cancelling"):
        _require(
            all(previous[k] == progress[k] for k in ("file_id", "table_id", "stage_id"))
            and progress.get("standalone_import") == previous.get("standalone_import"),
            "migration copy or cancellation identity changed",
        )
    if previous["operation"] == "rewrap" and target == "complete":
        _require(
            previous.get("successor") == progress.get("successor"),
            "verified rewrap successor changed",
        )
    if previous["operation"] == "rewrap" and phase == "cancelling":
        _require(
            all(
                previous.get(k) == progress.get(k)
                for k in ("rewrap_version", "rewrap_presence")
            ),
            "rewrap candidate changed",
        )
    if previous["operation"] == "rotate" and "file_id" in previous:
        _require(
            progress.get("file_id", progress.get("cancelled_version"))
            == previous["file_id"],
            "rotation successor changed",
        )
    if phase == "copying" and target in {"copying", "staged", "complete"}:
        minimum = previous["rows"] + int(target == "copying")
        _require(
            progress["rows"] >= minimum,
            "rotation progress regressed"
            if previous["operation"] == "rotate"
            else "migration progress regressed",
        )
    elif phase != "planned" or target == "cancelling":
        _require(
            progress.get("rows") == previous.get("rows"), "checkpoint rows changed"
        )


def _load(path, secret, initial, *, directory=None):
    if directory is not None:
        _check_directory(path, directory)
    try:
        fd = os.open(
            path if directory is None else path.name,
            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
            dir_fd=directory,
        )
    except FileNotFoundError:
        return initial
    with os.fdopen(fd, "rb") as stream:
        info = _private_checkpoint(fd)
        state = json.loads(
            stream.read(MAX_CHECKPOINT_BYTES + 1), object_pairs_hook=unique_fields
        )
        _require(isinstance(state, dict), "invalid lifecycle checkpoint")
        tag = state.pop("tag", "")
        _require(
            isinstance(tag, str)
            and tag.isascii()
            and hmac.compare_digest(tag, _tag(state, secret)),
            "unauthenticated lifecycle checkpoint",
        )
        _validate_checkpoint(state, initial)
        if directory is not None:
            # A lost reply may have left a synced file with an unsynced rename.
            # Confirm that rename before resuming any side effect.
            os.fsync(directory)
            _check_directory(path, directory)
        _require(
            file_generation(info)
            == file_generation(os.fstat(fd))
            == file_generation(path.lstat()),
            "lifecycle checkpoint changed during resume",
        )
        return state


def _generation(path, directory):
    _check_directory(path, directory)
    try:
        info = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return None
    return file_generation(info)


def _checkpoint_bytes(state, secret):
    expected = json.dumps(dict(state, tag=_tag(state, secret))).encode()
    if len(expected) > MAX_CHECKPOINT_BYTES:
        raise ValueError("oversized lifecycle checkpoint")
    return expected


def _save(path, directory, state, secret, prior, before_publish=None):
    expected = _checkpoint_bytes(state, secret)

    def check_prior():
        if before_publish is not None:
            before_publish()
        _require(
            _generation(path, directory) == prior,
            "lifecycle checkpoint changed during staging",
        )

    return publish_checkpoint_bytes(directory, path, expected, replace_if=check_prior)


class CheckpointPin:
    """Track the cursor and its lock directory across offline store opens."""

    def __init__(self, path, *, fleet_sha256=None):
        self.path = path
        self.fleet_sha256 = fleet_sha256
        self.directory = self._parent_identity()
        self.generation = self._observe()
        self._admission = None

    def _step(self, initial, secret, phase, cancel, reclaim, copy_file_id):
        # A first intent has no authenticated file yet. Bind its plan, store,
        # operator and requested action even when the generation is absent.
        return _tag(
            dict(
                initial,
                generation=self.generation,
                fleet_sha256=self.fleet_sha256,
                verify_phase=phase,
                cancel=cancel,
                copy_file_id=copy_file_id,
                reclaim=reclaim,
            ),
            secret,
        )

    def admit(self, initial, secret, phase, cancel, reclaim, copy_file_id):
        """Bind one approved action to this exact member and checkpoint cut."""
        _require(self._admission is None, "lifecycle step already admitted")
        self.check(before_resume=True)
        self._admission = self._step(
            initial, secret, phase, cancel, reclaim, copy_file_id
        )

    def check_admission(
        self, initial, secret, phase, cancel, reclaim, copy_file_id, *, dry_run=False
    ):
        # A single-store preview observes a generation without opening a
        # writer. Such a pin has never authenticated the requested action.
        if self._admission is None:
            _require(self.fleet_sha256 is None, "fleet member was not admitted")
            _require(dry_run, "lifecycle step was not admitted")
            return
        _require(
            hmac.compare_digest(
                self._admission,
                self._step(initial, secret, phase, cancel, reclaim, copy_file_id),
            ),
            "lifecycle admission changed",
        )

    def _parent_identity(self, fd=None):
        # A first intent has no file to pin. Its parent is also the lock
        # domain, and must survive the gap between admission and publication.
        try:
            info = self.path.parent.stat() if fd is None else os.fstat(fd)
        except FileNotFoundError:
            return None
        return info.st_dev, info.st_ino

    def check_directory(self, fd=None):
        _require(
            self._parent_identity(fd) == self.directory,
            "lifecycle checkpoint directory changed before resume",
        )

    def _observe(self):
        try:
            info = self.path.lstat()
        except FileNotFoundError:
            return None
        _require(stat.S_ISREG(info.st_mode), "invalid fleet member checkpoint")
        return file_generation(info)

    def check(self, *, before_resume=False):
        # An absent cursor can remain absent across a directory replacement.
        self.check_directory()
        _require(
            self._observe() == self.generation,
            "fleet member checkpoint changed before resume"
            if before_resume
            else "fleet member checkpoint changed during rollout",
        )


def check_fleet_directory(directory, expected, *, member=False):
    """Keep both the directory identity and its private access across resume."""
    current = directory.lstat()
    label = "member" if member else "state"
    _require(
        os.path.samestat(current, expected)
        and stat.S_ISDIR(current.st_mode)
        and current.st_uid == os.geteuid()
        and current.st_mode & 0o077 == 0,
        f"fleet {label} directory changed or no longer private",
    )


@contextmanager
def admit_checkpoint_set(directory, expected, *, dry_run):
    """Read a fleet's member receipts under the publishers' directory lock."""
    if expected is None:
        # An initial preview has no member directory to create or sync.
        _require(dry_run, "missing fleet checkpoint directory")
        yield
        return
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        _require(
            os.path.samestat(os.fstat(fd), expected), "fleet member directory changed"
        )
        check_fleet_directory(directory, expected, member=True)
        yield
        # The previous process may have lost a reply after renaming a receipt
        # but before syncing its parent. Confirm the whole cut once before
        # opening even the first store. The caller rechecks every pin on exit.
        if not dry_run:
            os.fsync(fd)
        check_fleet_directory(directory, expected, member=True)
    finally:
        os.close(fd)


class LockedCheckpoint:
    """Bind one cursor to its loaded generation under a caller-held directory lock."""

    def __init__(self, path, directory, secret, initial, *, dry_run=False, fleet=None):
        self.path = path
        self.directory = directory
        self.secret = secret
        self._initial = dict(initial)
        if initial["operation"] != "fleet":
            _require(
                _checkpoint_scope(path, directory)
                == initial.get("checkpoint_location_sha256"),
                "lifecycle checkpoint location changed before resume",
            )
        self.dry_run = dry_run
        self.fleet = fleet
        _require(
            (initial["operation"] == "fleet") == (fleet is not None),
            "missing or unexpected fleet context",
        )
        self.generation = _generation(path, directory)
        self._state = _load(
            path, secret, self._initial, directory=None if dry_run else directory
        )
        if fleet is not None:
            _validate_fleet(self._state, self._initial, *fleet)
        self.check()

    @property
    def state(self):
        # Member and fleet checkpoints contain only scalar fields. Callers
        # can prepare the next batch without changing the authenticated base.
        return self._state.copy()

    def check(self):
        _require(
            _generation(self.path, self.directory) == self.generation,
            "lifecycle checkpoint changed during operation",
        )

    def check_initial_staging(self):
        """Accept only interrupted writes of this first intent in a new state dir."""
        self.check()
        _require(self.generation is None, "existing lifecycle checkpoint")
        expected = _checkpoint_bytes(self._initial, self.secret)
        # Check the public prefix and syntax only for a torn tag. A partial
        # authenticator must never be compared with a secret-derived prefix.
        public = json.dumps(dict(self._initial, tag="")).encode()[:-2]

        def initial_write(data):
            if len(data) == len(expected):
                return hmac.compare_digest(data, expected)
            if len(data) <= len(public):
                return public.startswith(data)
            return data.startswith(public) and re.fullmatch(
                rb'[0-9a-f]{1,64}|[0-9a-f]{64}"', data[len(public) :]
            )

        # A process can die before the first rename. Never promote, delete or
        # use these uncommitted bytes as progress, even if fully written.
        for name in os.listdir(self.directory):
            _require(
                re.fullmatch(r"[.]lifecycle-[0-9a-f]{32}", name),
                "expected empty fleet state directory",
            )
            fd = os.open(
                name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.directory
            )
            with os.fdopen(fd, "rb") as stream:
                info = _private_checkpoint(fd)
                data = stream.read(MAX_CHECKPOINT_BYTES + 1)
                _require(
                    len(data) == info.st_size
                    and initial_write(data)
                    and file_generation(info)
                    == file_generation(os.fstat(fd))
                    == file_generation(
                        os.stat(name, dir_fd=self.directory, follow_symlinks=False)
                    ),
                    "unexpected lifecycle staging file",
                )
        self.check()

    def save(self, progress, *, before_publish=None):
        _require(not self.dry_run, "cannot publish dry-run checkpoint")
        self.check()
        progress = dict(progress)
        _validate_checkpoint(progress, self._initial)
        if self.fleet is not None:
            _validate_fleet(progress, self._initial, *self.fleet)
            if confirmed_members(self._state, self.fleet[1]) == confirmed_members(
                progress, self.fleet[1]
            ):
                _require(
                    self._state.get("receipts_sha256")
                    == progress.get("receipts_sha256"),
                    "published fleet member receipts changed",
                )
            if self._state["phase"] == "verifying" and self.fleet[0] == "retire":
                _require(
                    progress["phase"] == "verified",
                    "fleet retirement requires verification",
                )
        _validate_transition(self._state, progress)
        self.generation = _save(
            self.path,
            self.directory,
            progress,
            self.secret,
            self.generation,
            before_publish,
        )
        # Keep the identity from the open, synced descriptor. A fresh stat
        # alone could accept a same-content replacement after close.
        _require(
            self.generation is not None
            and _generation(self.path, self.directory) == self.generation
            and _load(self.path, self.secret, self._initial) == progress,
            "lifecycle checkpoint changed after publication",
        )
        self.check()
        self._state = progress
        return self.state


def _bind_active(state, active):
    # Check the same authenticated dependency projection across invocations
    # that confirm_active_dependencies checks during a single inventory read.
    digest = canonical_json_sha256(active)
    _require(
        state.get("active_dependencies_sha256", digest) == digest,
        "active dependencies changed since verification",
    )
    return dict(state, active_dependencies_sha256=digest)


def confirm_inventory(table, secret, active, inventory, policy, *, deadline=None):
    """Recheck the catalog and physical generation observations as one cut."""
    check_deadline(deadline)
    confirm_active_dependencies(table, secret, active)
    # A published rewrap can retain a writer fence without a pending
    # generation. The signed cancellation and cutover records also live in
    # the enrollment, independently of the active envelope descriptors.
    check_deadline(deadline)
    _require(table.policy() == policy, "managed policy changed during verification")
    # A retired or cancelled file can reappear during policy verification,
    # even when both active envelope identities remain unchanged. The SDK
    # returns tracked entries in catalog order and sorts untracked entries.
    check_deadline(deadline)
    _require(
        table.file_inventory(operator_secret=secret) == inventory,
        "managed generation inventory changed during verification",
    )
    check_deadline(deadline)


def require_finished_rewrap(policy):
    # Native publication can change the active file before releasing
    # the writer fence. At this point the inventory has no pending row.
    _require(policy.get("file_rewrap") is None, "unfinished file rewrap")


@contextmanager
def _active_inventory(
    table,
    expected,
    secret,
    *,
    allow_pending=False,
    pin_active=None,
    expected_table_id=None,
    deadline=None,
):
    """Pin operation-specific files before the second blocking SDK inventory."""
    check_deadline(deadline)
    keys = table.key_dependencies(operator_secret=secret, include_descriptors=True)
    _require(keys["file_id"] == expected, "active file changed")
    check_deadline(deadline)
    inventory = table.file_inventory(operator_secret=secret)
    files = inventory["file_generations"]
    active = [item for item in files if item["role"] == "active"]
    _require(
        len(active) == 1 and active[0]["presence"] == "file", "missing active file"
    )
    roles = {"active", "retired", "cancelled"}
    if allow_pending:
        roles.add("pending")
    _require(
        all(
            item["role"] in roles and item["presence"] in {"missing", "file"}
            for item in files
        ),
        "unresolved generation",
    )
    check_deadline(deadline)
    policy = table.policy()
    check_deadline(deadline)
    if not allow_pending:
        require_finished_rewrap(policy)
    if expected_table_id is not None:
        _require(
            all(
                type(observed) is int and observed == expected_table_id
                for observed in (
                    inventory.get("table_id"),
                    policy.get("policy", {}).get("table_id"),
                )
            ),
            "migration table identity changed",
        )
    if pin_active is not None:
        _require(
            inventory["table_id"] == policy["policy"]["table_id"],
            "managed table identity mismatch",
        )
        pin_active(inventory["table_id"], active[0]["version"])
        check_deadline(deadline)
    # Inventory records a suffix and presence, not the underlying inode.
    # Hold the retained file (or its absence) across the same checks as the
    # active file. No caller may publish or mutate inside this observation.
    yield keys, files, policy, active[0]
    confirm_inventory(table, secret, keys, inventory, policy, deadline=deadline)
    if pin_active is not None:
        # Offline inventory closes the active writer before authentication.
        # Keep that cut through both reads, publication and database close.
        pin_active(inventory["table_id"], active[0]["version"])
        check_deadline(deadline)


def migration_reservations(db, secret):
    """Use the same reservation identities for discovery, publication and cleanup."""
    # Validation may already have spent this turn listing the catalog. A
    # retained stage can require a second authenticated listing before use.
    operation_control.check()
    jobs = db.pending_plaintext_migrations(operator_secret=secret)
    operation_control.check()
    _require(isinstance(jobs, list), "missing native migration inventory")
    seen = set()
    for job in jobs:
        _require(isinstance(job, dict), "invalid migration reservation")
        _require_stage_identity(job.get("table_id"), job.get("stage_id"))
        _require(
            valid_name(job.get("table"))
            and job["table"] != "default"
            and _hex(job.get("file_id"), 32) != "00" * 16,
            "invalid migration target or file ID",
        )
        # The stage directory is shared by the catalog and named by stage_id
        # alone. Check every claim before selecting one import by table name.
        for field in ("table", "table_id", "stage_id", "file_id"):
            identity = (field, job[field])
            _require(identity not in seen, "ambiguous migration reservation")
            seen.add(identity)
    return jobs


# Match the reservation owner exactly, including an explicitly adopted stage.
def _verified_job(db, plan, receipt, secret, pin_stage=None, *, operation_id=None):
    # The native catalog authenticates this digest along with the reservation.
    # Reading it needs neither the plaintext source nor a second file scan.
    jobs = [
        job
        for job in migration_reservations(db, secret)
        if job["table"] == plan["table"]
    ]
    _require(len(jobs) == 1, "migration reservation changed")
    job = jobs[0]
    _require(
        job.get("state") == "verified"
        and job.get("operation_id") == operation_id
        and job.get("file_id") == receipt["file_id"]
        and job.get("source_sha256") == plan["source_sha256"]
        and type(job.get("rows")) is int
        and job["rows"] == receipt["rows"],
        "migration reservation changed",
    )
    _require(valid_nonempty_pin(job.get("file_sha256")), "invalid staged file digest")
    if pin_stage is not None:
        # Discovery authenticates the reservation without opening its file.
        # Hold the native stage through close and fleet acknowledgement.
        pin_stage(job["table_id"], job["stage_id"])
        operation_control.check()
    return job


def _stage_identity(job):
    return dict(
        table_id=job["table_id"],
        stage_id=job["stage_id"],
        staged_file_sha256=job["file_sha256"],
    )


def _verified_stage(db, plan, receipt, secret, pin_stage=None, *, operation_id=None):
    return _stage_identity(
        _verified_job(db, plan, receipt, secret, pin_stage, operation_id=operation_id)
    )


def _published_migration(
    db, table, plan, state, secret, pin_active=None, *, deadline=None
):
    # The table handle may predate publication. Confirm catalog visibility
    # after reading the active generation on initial completion and on retry.
    with _active_inventory(
        table,
        state["file_id"],
        secret,
        pin_active=pin_active,
        expected_table_id=state["table_id"],
        deadline=deadline,
    ) as (active, _, _, _):
        receipt = _bind_active(state, active)
    _require(plan["table"] in db.list_tables(), "migration no longer published")
    check_deadline(deadline)
    return receipt


def migration_window(
    db, plan, secret, check, limits, pins, *, operation_id, after, expected=None
):
    """Copy one approved window, including a replay after a missing acknowledgement."""
    if budget := operation_control.current():
        _require(limits.max_rows <= budget.max_rows, "migration exceeds row limit")
        check_source_size(pins, budget)
    with open_pinned(pins):
        check()
        receipt = db.migrate_plaintext_table(
            plan["table"],
            plan["schema"],
            source=plan["source"],
            source_sha256=plan["source_sha256"],
            operator_secret=secret,
            stage_only=True,
            max_rows=limits.max_rows,
            after_rows=after,
            operation_id=operation_id,
            **copy_limits(limits.deadline, limits.memory_bytes),
        )
        check()
        _require(current_generations(pins), "migration source changed during copy")
    file_id = _hex(receipt["file_id"], 32)
    count = receipt["rows"]
    verified = receipt["verified"]
    _require(
        type(verified) is bool
        and type(count) is int
        and after <= count <= after + limits.max_rows
        and (verified or count > after)
        and receipt["source_sha256"] == plan["source_sha256"]
        and (expected is None or expected == file_id),
        "invalid migration window receipt",
    )
    return dict(
        file_id=file_id,
        rows=count,
        source_sha256=plan["source_sha256"],
        verified=verified,
    )


def _member_owner(state):
    # The standalone commands identify a job by its authenticated slot.
    # Use the same idempotency key on every retry, including a first page
    # that committed before the caller learned its private file identity.
    return canonical_json_sha256(
        [
            {
                "migrate": "antfly/managed/plaintext-copy/v1",
                "rewrap": "antfly/managed/file-rewrap/v1",
            }[state["operation"]],
            state["plan_sha256"],
            state["checkpoint_location_sha256"],
            state.get("fleet_sha256"),
        ]
    )[:32]


def _migration_page(
    db, plan, state, secret, check, pin_stage, budget, *, resuming, store_pin
):
    owner = _member_owner(state)
    after = state.get("rows", 0)
    if resuming:
        jobs = [
            job
            for job in migration_reservations(db, secret)
            if job["table"] == plan["table"]
        ]
        check()
        _require(jobs or state["phase"] == "planned", "migration stage disappeared")
        if jobs:
            job = jobs[0]
            _require(
                job.get("operation_id") == owner
                and job["source_sha256"] == plan["source_sha256"]
                and job["state"] in ("copying", "verified")
                and all(
                    job[k] == state[k]
                    for k in ("file_id", "stage_id", "table_id")
                    if k in state
                ),
                "migration reservation changed",
            )
            if job["state"] == "verified":
                # The last page may have committed before its receipt. The
                # exact sealed stage is sufficient even after source removal.
                _require(
                    type(job["rows"]) is int
                    and after <= job["rows"] <= after + budget.max_rows,
                    "unexpected completed stage",
                )
                return None, job
            if store_pin is not None:
                store_pin.check_stage_size(job, budget.max_bytes, after=after)
    pins = pin_file(plan["source"])
    check_source_size(pins, budget)
    receipt = migration_window(
        db,
        plan,
        secret,
        check,
        budget,
        pins,
        operation_id=owner,
        after=after,
        expected=state.get("file_id"),
    )
    if receipt["verified"]:
        return receipt, None
    file_id = receipt["file_id"]
    reserved = _copy_reservation(
        db,
        plan,
        secret,
        file_id,
        check,
        state.get("table_id"),
        state.get("stage_id"),
        operation_id=owner,
    )
    _require(reserved is not None, "missing private migration stage")
    table_id, stage_id = reserved
    if pin_stage is not None:
        pin_stage(table_id, stage_id)
    check()
    return dict(
        state,
        phase="copying",
        rows=receipt["rows"],
        file_id=file_id,
        table_id=table_id,
        stage_id=stage_id,
    ), None


def _migrate(
    db,
    plan,
    state,
    secret,
    check,
    pin_active,
    pin_stage,
    *,
    verified_deadline=None,
    before_publish=None,
    operation_id=None,
    page_budget=None,
    resuming=False,
    store_pin=None,
):
    name = plan["table"]
    table = db.protected_table(name)
    stage = state["phase"] in ("planned", "copying")
    installed = not stage and name in db.list_tables()
    if not installed:
        check()
        receipt = None
        expected = state
        if page_budget is not None:
            operation_id = _member_owner(state)
            # A member can have less time than the enclosing controller.
            # Preserve that cutoff for both the native copy and sealed replay.
            verified_deadline = page_budget.limit("deadline", verified_deadline)
            if stage:
                receipt, sealed = _migration_page(
                    db,
                    plan,
                    state,
                    secret,
                    check,
                    pin_stage,
                    replace(page_budget, deadline=verified_deadline),
                    resuming=resuming,
                    store_pin=store_pin,
                )
                if sealed is not None:
                    expected = sealed
                elif receipt.get("phase") == "copying":
                    return receipt
        if receipt is None:
            # Compare against exactly the stage authenticated before the
            # cutover. The finish API cannot start a new plaintext copy.
            job = _verified_job(db, plan, expected, secret, operation_id=operation_id)
            _require(
                all(
                    state.get(field) == value or (stage and field not in state)
                    for field, value in _stage_identity(job).items()
                ),
                "staged file digest changed or migration reservation changed",
            )
            budget = page_budget or operation_control.current()

            def check_stage():
                if store_pin is not None and budget is not None:
                    store_pin.check_stage_size(job, budget.max_bytes)
                check()

            check_stage()
            if not stage and before_publish is not None:
                before_publish(False)
                check_stage()
            receipt = db.finish_plaintext_migration(
                name,
                plan["schema"],
                reservation=job,
                operator_secret=secret,
                publish=not stage,
                timeout_ms=remaining_timeout_ms(verified_deadline),
            )
            _require(
                receipt["file_id"] == expected["file_id"]
                and receipt["rows"] == expected["rows"],
                "migration receipt changed",
            )
        _require(
            receipt["source_sha256"] == plan["source_sha256"]
            and type(receipt["rows"]) is int
            and 0 <= receipt["rows"] < 2**64,
            "invalid migration receipt",
        )
        file_id = _hex(receipt["file_id"], 32)
        check()
        if stage:
            return dict(
                state,
                phase="staged",
                file_id=file_id,
                rows=receipt["rows"],
                **_verified_stage(
                    db, plan, receipt, secret, pin_stage, operation_id=operation_id
                ),
            )
        _require(
            state["file_id"] == file_id and state["rows"] == receipt["rows"],
            "migration receipt changed",
        )
    # Publication may have committed before its caller received the reply.
    elif before_publish is not None:
        before_publish(True)
    return dict(
        _published_migration(
            db, table, plan, state, secret, pin_active, deadline=verified_deadline
        ),
        phase="complete",
    )


def _copy_reservation(
    db,
    plan,
    secret,
    file_id,
    check,
    table_id=None,
    stage_id=None,
    *,
    operation_id=None,
    jobs=None,
):
    """Resolve an unverified import by both its catalog name and reserved file."""
    if jobs is None:
        jobs = migration_reservations(db, secret)
    check()
    tables = db.list_tables()
    check()
    _require(isinstance(tables, list), "missing native migration inventory")
    _require(plan["table"] not in tables, "cannot cancel published migration")
    matches = [
        job
        for job in jobs
        if job["table"] == plan["table"]
        or job["file_id"] == file_id
        or (table_id is not None and job["table_id"] == table_id)
        or (stage_id is not None and job["stage_id"] == stage_id)
    ]
    if not matches:
        return None
    _require(len(matches) == 1, "ambiguous migration reservation")
    job = matches[0]
    _require(
        job["table"] == plan["table"]
        and job["file_id"] == file_id
        and job.get("operation_id") == operation_id
        and job["source_sha256"] == plan["source_sha256"]
        and (table_id is None or job["table_id"] == table_id)
        and (stage_id is None or job["stage_id"] == stage_id)
        and job["state"] in ("copying", "cancelling")
        and job["file_sha256"] is None,
        "migration reservation changed or already verified",
    )
    return job["table_id"], job["stage_id"]


def _cancel_copy(
    db,
    plan,
    state,
    secret,
    file_id,
    save,
    check,
    confirm_checkpoint,
    pin_predecessor,
    pin_stage,
    *,
    operation_id=None,
    standalone=False,
):
    """Discard only a pinned native copy. A lost reply may leave no reservation."""
    first = state["phase"] in ("planned", "copying")
    if standalone and state.get("standalone_import"):
        operation_id = None
    if first:
        jobs = migration_reservations(db, secret)
        if (
            standalone
            and state["phase"] == "planned"
            and any(
                job["file_id"] == file_id and job.get("operation_id") is None
                for job in jobs
            )
        ):
            # A directly interrupted SDK import has no operation ID.
            # Bind that absence into the intent before cleanup.
            state = dict(state, standalone_import=True)
            operation_id = None
        found = _copy_reservation(
            db,
            plan,
            secret,
            file_id,
            check,
            state.get("table_id"),
            state.get("stage_id"),
            operation_id=operation_id,
            jobs=jobs,
        )
        _require(found is not None, "missing interrupted migration")
        table_id, stage_id = found
    else:
        file_id, table_id, stage_id = (
            state["file_id"],
            state["table_id"],
            state["stage_id"],
        )
    if pin_predecessor is not None:
        pin_predecessor(table_id, None, "missing")
    if first:
        state = save(
            dict(
                state,
                phase="cancelling",
                file_id=file_id,
                table_id=table_id,
                stage_id=stage_id,
            )
        )

    def still_pending():
        return (
            _copy_reservation(
                db,
                plan,
                secret,
                file_id,
                check,
                table_id,
                stage_id,
                operation_id=operation_id,
            )
            is not None
        )

    # The coordinator and the native catalog each persist a cancellation
    # intent before unlink. If the native catalog already dropped the name,
    # confirm absence under the original intent without dispatching again.
    pending = still_pending()
    confirm_checkpoint(state, "migration cancellation intent changed")
    if state["phase"] == "cancelled":
        _require(not pending, "cancelled migration reappeared")
    _require(pending or not first, "migration disappeared before cancellation")
    if pending:
        check()
        db.cancel_plaintext_copy(plan["table"], file_id=file_id, operator_secret=secret)
        check()
        _require(not still_pending(), "migration cancellation not confirmed")
    if pin_stage is not None:
        pin_stage(table_id, stage_id, cancelled=True)
    if state["phase"] == "cancelled":
        check()
        return state
    return save(dict(state, phase="cancelled"))


def _rewrap_owner(record, field):
    """An unscoped one-shot rewrap cannot resume a controller-owned copy."""
    owner = record.get(field)
    return None if owner is None else _raw(owner).hex()


def _verify_rewrap_cancellation(
    plan, state, candidate, files, policy, active, *, operation_id=None
):
    """Return the settled physical copy or absence to hold through publication."""
    version = state.get("rewrap_version")
    presence = state.get("rewrap_presence")
    if candidate:
        _require(
            version == candidate["rewrap_version"]
            and presence == candidate["rewrap_presence"],
            "rewrap candidate changed",
        )
        return
    if version is None:
        return
    # Native cancellation retains a signed dependency only if the copy
    # existed. A lost reply must not turn a missing reservation into proof
    # that an installed successor was accounted for.
    retained = [f for f in files if f["version"] == version]
    records = [
        record
        for record in (policy.get("retired_generations") or {}).get("files", [])
        if record["version"] is not None and _raw(record["version"]).hex() == version
    ]
    if presence == "missing":
        _require(not retained and not records, "unexpected rewrap cancellation record")
        return version, "missing"
    _require(
        len(retained) == 1
        and retained[0]["role"] == "cancelled"
        and len(records) == 1
        and records[0].get("cancelled_rewrap") is True
        and _rewrap_owner(records[0], "rewrap_operation_id") == operation_id
        and records[0].get("cancelled_rekey") is None
        and _raw(records[0]["keys"]["file_id"]).hex() == plan["expected_file_id"]
        and records[0]["keys"]["file_wrapping_key_id"] == plan["key_id"]
        and records[0]["keys"]["field_wrapping_key_id"]
        == active["field_wrapping_key_id"]
        and records[0]["keys"].get("file_envelope_sha256") is None,
        "missing or changed rewrap cancellation record",
    )
    # A renamed copy is retained until a separate reclaim. A later cold
    # check can legitimately observe its absence under the same receipt.
    return version, retained[0]["presence"]


def _rewrap_observation(
    table,
    plan,
    secret,
    pin_active=None,
    pin_predecessor=None,
    *,
    cancellation=None,
    require_source=True,
    operation_id=None,
    successor=None,
    deadline=None,
):
    """Identify the original pair or the authorized successor, including native fences."""
    with _active_inventory(
        table,
        plan["expected_file_id"],
        secret,
        allow_pending=True,
        pin_active=pin_active,
        deadline=deadline,
    ) as inventory:
        result = _rewrap_state(
            inventory,
            plan,
            pin_predecessor,
            cancellation,
            require_source,
            operation_id=operation_id,
        )
        if successor is not None:
            _require(
                result[1] and _installed_file_rewrap(inventory) == successor,
                "verified rewrap successor changed",
            )
        return result


def _rewrap_state(
    inventory, plan, pin_predecessor, cancellation, require_source, *, operation_id=None
):
    active, files, policy, current = inventory
    version = current["version"]
    scope = plan["scope"]
    managed_descriptors([dict(active, table=plan["table"])], required=True)
    details = active["key_dependencies"]
    other = ("field" if scope == "file" else "file") + "_envelope_sha256"
    target = scope + "_envelope_sha256"
    published = active[scope + "_wrapping_key_id"] == plan["key_id"]
    _require(
        details[other] == plan[other]
        and (details[target] != plan[target]) == published,
        "rewrap envelope changed",
    )
    job = policy.get("file_rewrap")
    pending = [item for item in files if item["role"] == "pending"]
    _require(
        len(pending) == int(job is not None and not published),
        "unexpected pending generation",
    )
    _require(
        len({item["version"] for item in files}) == len(files),
        "duplicate rewrap generation",
    )
    previous = plan["version"]
    retained = None
    if scope == "file" and published:
        prior = [
            row
            for row in (policy.get("retired_generations") or {}).get("files", [])
            if (None if row["version"] is None else _raw(row["version"]).hex())
            == previous
        ]
        predecessor = next((row for row in files if row["version"] == previous), None)
        _require(
            version is not None
            and version != previous
            and len(prior) == 1
            and _rewrap_owner(prior[0], "rewrap_operation_id") == operation_id
            and _raw(prior[0]["keys"]["file_id"]).hex() == active["file_id"]
            and _raw(prior[0]["keys"]["file_envelope_sha256"]).hex()
            == plan["file_envelope_sha256"]
            and predecessor is not None
            and predecessor["role"] == "retired"
            and (not require_source or predecessor["presence"] == "file"),
            "rewrap predecessor changed",
        )
        # A completed receipt can outlive a separate predecessor reclaim.
        # Keep the observed absence pinned through close and peer checks.
        retained = previous, predecessor["presence"]
    else:
        _require(version == previous, "rewrap source version changed")
    if job is not None:
        source = job["source_version"]
        successor = _raw(job["successor"]["version"]).hex()
        _require(
            scope == "file"
            and _rewrap_owner(job, "operation_id") == operation_id
            and job["published"] is published
            and _raw(job["file_id"]).hex() == active["file_id"]
            and (None if source is None else _raw(source).hex()) == previous
            and job["successor"]["wrapping_key_id"] == plan["key_id"]
            and successor == (version if published else pending[0]["version"]),
            "different file rewrap in progress",
        )
    if (
        operation_id is not None
        and scope == "file"
        and not published
        and job is None
        and (cancellation is None or cancellation["rewrap_presence"] == "missing")
    ):
        # An absent reservation is not a clean cancellation if this
        # operation already owns a retained copy under a different name.
        history = (policy.get("retired_generations") or {}).get("files", [])
        _require(
            all(
                _rewrap_owner(row, "rewrap_operation_id") != operation_id
                for row in history
            ),
            "unaccounted retained file rewrap",
        )
    candidate = {}
    if pending:
        candidate = dict(
            rewrap_version=pending[0]["version"], rewrap_presence=pending[0]["presence"]
        )
    if cancellation is not None:
        retained = _verify_rewrap_cancellation(
            plan,
            cancellation,
            candidate,
            files,
            policy,
            active,
            operation_id=operation_id,
        )
    if retained is not None and pin_predecessor is not None:
        pin_predecessor(policy["policy"]["table_id"], *retained)
    return active, published, job is not None, candidate


def _installed_file_rewrap(inventory):
    active, _, _, selected = inventory
    return dict(
        version=selected["version"],
        file_envelope_sha256=active["key_dependencies"]["file_envelope_sha256"],
    )


@dataclass(frozen=True)
class _FileRewrap:
    active: dict
    published: bool
    pending: bool
    reservation: dict
    successor: dict | None
    table_id: int


def observe_file_rewrap(
    table,
    plan,
    secret,
    progress,
    operation_id,
    phase,
    pin=None,
    *,
    final=False,
    deadline=None,
):
    """Pin both halves of the cutover before the second SDK inventory."""
    publishing = phase in ("publish", "retire")
    cancellation = progress if "rewrap_version" in progress else None

    def current(table_id, version):
        # Keep the same physical pin for each generation across the
        # catalog swap. Only the file receiving a fence change may be
        # written in place, never replaced under the checked name.
        if publishing and version == plan["version"]:
            pin.pin_predecessor(table_id, version, "file")
        elif final or phase in ("verify", "retire"):
            pin.pin_cold_active(table_id, version)
        else:
            pin.pin_active(table_id, version)

    with _active_inventory(
        table,
        plan["expected_file_id"],
        secret,
        allow_pending=True,
        pin_active=current if pin is not None else None,
        deadline=deadline,
    ) as inventory:
        active, published, pending, candidate = _rewrap_state(
            inventory,
            plan,
            pin.pin_predecessor if pin is not None else None,
            cancellation,
            True,
            operation_id=operation_id,
        )
        _, _, policy, _ = inventory
        job = policy.get("file_rewrap")
        if not published and "source" in progress:
            _require(
                canonical_json_sha256(active) == progress["source"],
                "rewrap source changed",
            )
        if candidate:
            version = candidate["rewrap_version"]
            presence = candidate["rewrap_presence"]
            _require(_hex(version, 32) != "00" * 16, "invalid file rewrap version")
            table_id = policy["policy"]["table_id"]
            if publishing:
                _require(presence == "file", "missing verified rewrap candidate")
                if pin is not None:
                    pin.pin_active(table_id, version)
            elif pin is not None and (presence == "file" or phase == "cancel"):
                pin.pin_predecessor(table_id, version, presence)
        receipt = None
        if job is not None and job.get("verified_envelope_sha256") is not None:
            sealed = _raw(job["verified_envelope_sha256"]).hex()
            _require(
                job["source_fenced"] is True
                and valid_nonempty_pin(sealed)
                and sealed != plan["file_envelope_sha256"]
                and (published or candidate["rewrap_presence"] == "file"),
                "invalid sealed rewrap candidate",
            )
            receipt = dict(
                version=_raw(job["successor"]["version"]).hex(),
                file_envelope_sha256=sealed,
            )
        if published:
            installed = _installed_file_rewrap(inventory)
            _require(
                not pending or receipt == installed, "published file rewrap changed"
            )
            receipt = installed
        if "successor" in progress and (pending or published or cancellation is None):
            _require(
                receipt == progress["successor"],
                "verified rewrap successor changed",
            )
        return _FileRewrap(
            active, published, pending, candidate, receipt, policy["policy"]["table_id"]
        )


def dispatch_file_rewrap(
    table, plan, secret, operation_id, before, *, publishing, allowance, deadline
):
    """Only stage a bounded copy or publish an authenticated cold-reopen receipt."""
    budget = operation_control.current()
    _require(
        allowance > 0 and (budget is None or allowance <= budget.max_bytes),
        "file rewrap exceeds byte limit",
    )
    claim = {}
    if before.successor is not None:
        claim["verified_successor"] = dict(before.successor)
    _require(not publishing or claim, "missing file rewrap proof")
    changed = table.rewrap_key(
        "file",
        plan["key_id"],
        operator_secret=secret,
        operation_id=operation_id,
        stage_only=not publishing,
        max_file_bytes=allowance,
        **_native_timeout(deadline),
        **claim,
    )
    check_deadline(deadline)
    _require(
        changed is True
        or (changed is False and before.published and not before.pending),
        "unexpected file rewrap result",
    )


def confirm_file_rewrap(before, after, *, publishing):
    _require(
        after.published is publishing
        and after.pending is not publishing
        and after.successor is not None
        and after.table_id == before.table_id
        and (
            not before.reservation
            or before.reservation["rewrap_version"] == after.successor["version"]
        )
        and (before.successor is None or after.successor == before.successor),
        "file rewrap successor not confirmed",
    )


def _staged_file_rewrap(
    table,
    plan,
    state,
    secret,
    check,
    save,
    store_pin,
    pin_active,
    pin_predecessor,
    deadline,
):
    """Seal one private file before admitting a cutover, even on first-call success."""
    owner = _member_owner(state)
    budget = operation_control.current()

    def allowance(before):
        maximum = (
            budget.max_bytes if budget is not None else operation_control.MAX_BYTES
        )
        if store_pin is None:
            return maximum
        source = store_pin.generation_size(before.table_id, plan["version"])
        # File rewrap leaves the predecessor intact. Reserve a second file
        # before copying and pass the remaining bytes into the native writer.
        _require(2 * source <= maximum, "file rewrap exceeds byte limit")
        return maximum - source

    if state["phase"] == "planned":
        source = observe_file_rewrap(
            table, plan, secret, state, owner, "execute", deadline=deadline
        )
        _require(not source.published, "file rewrap published before verification")
        check()
        dispatch_file_rewrap(
            table,
            plan,
            secret,
            owner,
            source,
            publishing=False,
            allowance=allowance(source),
            deadline=deadline,
        )
        # From this point the source must remain frozen through publication.
        # Only the verified candidate may receive a fence update in place.
        before = observe_file_rewrap(
            table,
            plan,
            secret,
            state,
            owner,
            "publish",
            store_pin,
            deadline=deadline,
        )
        confirm_file_rewrap(source, before, publishing=False)
        _require(
            canonical_json_sha256(source.active)
            == canonical_json_sha256(before.active),
            "rewrap source changed",
        )
        state = save(dict(state, phase="staged", successor=before.successor))
    else:
        _require(state["phase"] == "staged", "missing file rewrap proof")
        before = observe_file_rewrap(
            table,
            plan,
            secret,
            state,
            owner,
            "publish",
            store_pin,
            deadline=deadline,
        )
    if before.pending:
        check()
        dispatch_file_rewrap(
            table,
            plan,
            secret,
            owner,
            before,
            publishing=True,
            allowance=allowance(before),
            deadline=deadline,
        )
    # A lost publication reply can leave no job at all. Confirm that the
    # active generation and retained predecessor match the exact intent.
    after = observe_file_rewrap(
        table,
        plan,
        secret,
        state,
        owner,
        "publish",
        store_pin,
        final=True,
        deadline=deadline,
    )
    confirm_file_rewrap(before, after, publishing=True)
    if store_pin is None and (pin_active is not None or pin_predecessor is not None):
        active, published, pending, _ = _rewrap_observation(
            table,
            plan,
            secret,
            pin_active,
            pin_predecessor,
            operation_id=owner,
            deadline=deadline,
        )
        _require(
            published and not pending and active == after.active,
            "rewrap receipt changed",
        )
    check()
    return dict(_bind_active(state, after.active), phase="complete")


def cancel_file_rewrap(table, plan, secret, owner, deadline):
    """Release only the exact operation's private file reservation."""
    _require(plan["scope"] == "file" and owner is not None, "missing file rewrap owner")
    changed = table.rewrap_key(
        "file",
        plan["key_id"],
        operator_secret=secret,
        operation_id=owner,
        cancel=True,
        **_native_timeout(deadline),
    )
    check_deadline(deadline)
    _require(changed is True, "unexpected file rewrap cancellation result")


def _rewrap(
    table,
    plan,
    state,
    secret,
    cancel,
    check,
    pin_active,
    pin_predecessor,
    *,
    deadline=None,
    before_publish=None,
    operation_id=None,
):
    # File publication must go through the same sealed-copy adapter as the fleet.
    _require(
        plan["scope"] == "field" or cancel, "file rewrap requires staged publication"
    )
    cancellation = state if cancel else None
    active, published, pending, _ = _rewrap_observation(
        table,
        plan,
        secret,
        cancellation=cancellation,
        operation_id=operation_id,
        deadline=deadline,
    )
    if cancel:
        _require(not published, "cannot cancel published rewrap")
    mutate = pending or (not cancel and not published)
    if before_publish is not None:
        before_publish(published or pending)
    if mutate:
        check()
        if cancel:
            cancel_file_rewrap(table, plan, secret, operation_id, deadline)
        else:
            changed = table.rewrap_key(
                "field",
                plan["key_id"],
                operator_secret=secret,
                cancel=False,
                **_native_timeout(deadline),
            )
            _require(changed is True, "unexpected rewrap result")
    # Pin the final active and retained generations, including absence,
    # through SDK close and peer checks even after a lost native reply.
    if mutate or pin_active is not None or pin_predecessor is not None:
        check()
        active, published, pending, _ = _rewrap_observation(
            table,
            plan,
            secret,
            pin_active,
            pin_predecessor,
            cancellation=cancellation,
            operation_id=operation_id,
            deadline=deadline,
        )
    _require(not pending and published != cancel, "rewrap not confirmed")
    return dict(
        _bind_active(state, active), phase="cancelled" if cancel else "complete"
    )


def _rotation_file(policy, plan, *, rows=None, before_first_receipt=False):
    """Bind the native page result to the authenticated catalog reservation."""
    job = policy.get("field_rekey")
    _require(
        policy.get("file_rewrap") is None
        and job is not None
        and _raw(job["operation_id"]).hex() == plan["operation_id"]
        and _raw(job["source_file_id"]).hex() == plan["expected_file_id"]
        and (
            job["source_fenced"] is True
            or (before_first_receipt and job["source_fenced"] is False)
        )
        and job["file_key_id"] == plan["file_key_id"]
        and job["field_key_id"] == plan["field_key_id"]
        and type(job["rows_copied"]) is type(rows)
        and job["rows_copied"] == rows,
        "rotation reservation changed",
    )
    candidate = _hex(_raw(job["successor"]["file_id"]).hex(), 32)
    _require(
        candidate not in (plan["expected_file_id"], "00" * 16),
        "invalid rotation successor",
    )
    return candidate


def _rotation_policy(table, deadline):
    check_deadline(deadline)
    policy = table.policy()
    check_deadline(deadline)
    return policy


def _unacknowledged_successor(table, plan, *, deadline):
    # A crash can leave a signed reservation before even the source
    # fence or candidate file exists. Bind cancellation to that exact
    # successor, including after native cleanup loses its reply.
    policy = _rotation_policy(table, deadline)
    candidate = _cancelled_version(policy, plan)
    job = policy.get("field_rekey")
    if job is not None and job["rows_copied"] is None:
        _require(candidate is None, "ambiguous rotation cancellation")
        candidate = _rotation_file(policy, plan, before_first_receipt=True)
    return candidate


def _require_rotation_file(
    table,
    plan,
    state,
    secret,
    *,
    cancel,
    deadline,
    pin_candidate=None,
    pin_reservation=None,
    resuming=False,
):
    """Return the first-page reservation or a published (file, row count)."""
    if cancel and "rows" not in state:
        _require(
            _unacknowledged_successor(table, plan, deadline=deadline)
            == state.get("file_id"),
            "rotation successor changed",
        )
        return
    if "file_id" not in state:
        # A one-page rotation can reach cutover before even the first page
        # receipt arrives. Only the exact signed operation can settle it.
        if resuming and not cancel:
            policy = _rotation_policy(table, deadline)
            job = policy.get("field_rekey")
            if job is not None and job["rows_copied"] is None:
                # Native admission can commit before the first page returns.
                # Preserve its exact successor even without a durable row count.
                version = _rotation_file(policy, plan, before_first_receipt=True)
                if pin_reservation is not None:
                    pin_reservation(policy["policy"]["table_id"], version)
                    check_deadline(deadline)
                return version, None
            if (
                job is not None
                and _raw(job["operation_id"]).hex() == plan["operation_id"]
            ):
                rows = job["rows_copied"]
                _require(
                    type(rows) is int and 0 <= rows < 2**64,
                    "invalid published rotation count",
                )
                return _rotation_file(policy, plan, rows=rows), rows
        return
    if not cancel and pin_candidate is not None:
        # The offline executor knows the physical mount. Pin the writable
        # candidate directly instead of scanning every table on each page.
        policy = _rotation_policy(table, deadline)
        job = policy.get("field_rekey")
        if job is not None and job["rows_copied"] is None:
            _require(
                _rotation_file(policy, plan) == state["file_id"],
                "rotation successor changed",
            )
            pin_candidate(policy["policy"]["table_id"], state["file_id"])
            check_deadline(deadline)
            return
    check_deadline(deadline)
    files = table.file_inventory(operator_secret=secret)["file_generations"]
    observed = [
        (item["role"], item["presence"])
        for item in files
        if item["version"] == state["file_id"]
    ]
    allowed = {("pending", "file")}
    # Publication or cleanup can commit ahead of the checkpoint. A retry
    # may confirm exactly that successor, never provision a fresh one.
    if cancel:
        # A lost pending file cannot be resumed, but the signed reservation
        # still identifies the fence that native cancellation must release.
        allowed.add(("pending", "missing"))
        if state["phase"] == "cancelling":
            allowed.update({("cancelled", "file"), ("cancelled", "missing")})
    else:
        allowed.add(("active", "file"))
    _require(
        len(observed) == 1 and observed[0] in allowed,
        "rotation successor missing or changed",
    )
    policy = _rotation_policy(table, deadline)
    role = observed[0][0]
    if role == "cancelled":
        _require(
            _cancelled_version(policy, plan) == state["file_id"],
            "missing cancellation record for rotation successor",
        )
        return
    rows = None
    if role == "active":
        rows = (policy.get("field_rekey") or {}).get("rows_copied")
        _require(
            type(rows) is int
            and state["rows"] <= rows < 2**64
            and (state["phase"] != "staged" or rows == state["rows"]),
            "rotation publication missing or regressed",
        )
    _require(
        _rotation_file(policy, plan, rows=rows) == state["file_id"],
        "rotation successor changed",
    )
    if role == "active":
        return state["file_id"], rows


def rotation_window(
    table,
    plan,
    progress,
    secret,
    check,
    *,
    deadline,
    memory_bytes=None,
    claim=None,
    publish=False,
):
    """Retry a bounded native page or seal the exact verified successor."""
    if publish:
        _require(claim is not None, "missing rotation proof")
    previous = progress.get("rows", 0)
    if budget := operation_control.current():
        check_plan_limits(plan, budget)
        memory_bytes = budget.limit("memory_bytes", memory_bytes)
    # Admission and a writer intent can block on independent storage.
    # Compute the remaining allowance here, immediately before the SDK.
    limits = (
        copy_limits(deadline, memory_bytes)
        if memory_bytes is not None
        else _native_timeout(deadline)
    )
    response = table.rekey_field(
        **{k: plan[k] for k in _FIELDS["rotate"]},
        operator_secret=secret,
        stage_only=not publish,
        after_rows=previous if claim is None else None,
        verified_successor=claim,
        **limits,
    )
    check()
    rows = response["rows_copied"]
    _require(
        response["cancelled"] is False
        and response["complete"] is publish
        and type(rows) is int
        and 0 <= rows - previous <= plan["max_rows"]
        and rows < 2**64,
        "unexpected rotation outcome",
    )
    if publish:
        _require(
            response["file_id"] == progress["file_id"] and rows == progress["rows"],
            "rotation receipt mismatch",
        )
    return response


def _cancel_rotation(
    table, plan, state, secret, pin_active, pin_predecessor, *, deadline
):
    # Cleanup verifies the entire candidate before removal. Give it the
    # remaining turn time, without authorizing another copy batch.
    check_deadline(deadline)
    result = table.rekey_field(
        **{k: plan[k] for k in _FIELDS["rotate"]},
        operator_secret=secret,
        cancel=True,
        **_native_timeout(deadline),
    )
    check_deadline(deadline)
    _require(result["cancelled"] is True, "unexpected rotation cancellation")
    # The native cancellation result never publishes or copies a page.
    # Preserve the durable intent if the response contradicts that contract.
    _require(
        result.get("complete") is False
        and type(result.get("rows_copied")) is int
        and result["rows_copied"] == 0,
        "invalid rotation cancellation",
    )
    cleanup = result.get("cleanup")
    _require(cleanup != "deferred", "rotation cleanup deferred")
    _require(
        cleanup in ("removed", "absent") or (cleanup is None and "rows" not in state),
        "unconfirmed rotation cleanup",
    )
    _require(
        result.get("file_id") == plan["expected_file_id"],
        "cancelled source changed",
    )
    version, active = _cancelled_generation(
        table, plan, secret, pin_active, pin_predecessor, deadline=deadline
    )
    _require((version is None) == (cleanup is None), "missing cancellation record")
    _require(version == state.get("file_id"), "rotation successor changed")
    cancelled = _bind_active(state, active)
    cancelled.pop("file_id", None)
    return dict(cancelled, phase="cancelled", cancelled_version=version)


def _rotate(
    table,
    plan,
    state,
    secret,
    pin_active,
    pin_predecessor,
    *,
    deadline,
    reserved,
    pin_candidate,
    save,
    check,
):
    def step(*, claim=None):
        check()
        return rotation_window(
            table,
            plan,
            state,
            secret,
            lambda: check_deadline(deadline),
            deadline=deadline,
            claim=claim,
            publish=claim is not None,
        )

    if state["phase"] != "staged":
        result = step()
        rows = result["rows_copied"]
        policy = _rotation_policy(table, deadline)
        candidate = _rotation_file(policy, plan)
        _require(
            result["file_id"] == plan["expected_file_id"]
            and state.get("file_id", candidate) == candidate
            and (reserved is None or reserved[0] == candidate),
            "rotation successor changed",
        )
        progress = dict(state, rows=rows, file_id=candidate)
        if "staged_file_id" not in result:
            _require(rows > state.get("rows", 0), "rotation stalled")
            if pin_active is not None:
                pin_active(policy["policy"]["table_id"], candidate)
            return dict(progress, phase="copying")

        # The SDK cold-reopens this exact generation before returning a
        # staged ID. Persist its proof before dispatching any cutover. A
        # lost publication reply may never advance another copy page.
        _require(result["staged_file_id"] == candidate, "unexpected verified successor")
        if pin_candidate is not None:
            pin_candidate(policy["policy"]["table_id"], candidate)
        state = save(dict(progress, phase="staged"))

    claim = dict(file_id=state["file_id"], rows_copied=state["rows"])
    step(claim=claim)
    return _complete_rotation(
        table,
        plan,
        state,
        secret,
        pin_active,
        pin_predecessor,
        state["file_id"],
        state["rows"],
        deadline=deadline,
    )


def _complete_rotation(
    table,
    plan,
    state,
    secret,
    pin_active,
    pin_predecessor,
    file_id,
    rows,
    *,
    deadline=None,
):
    active = _verify_successor(
        table,
        plan,
        file_id,
        rows,
        secret,
        pin_active,
        pin_predecessor,
        require_source=True,
        deadline=deadline,
    )
    return dict(
        _bind_active(state, active), phase="complete", file_id=file_id, rows=rows
    )


def _cancelled_version(policy, plan):
    """Match the signed cancellation to exactly one reserved successor."""
    history = policy.get("retired_generations") or {}
    found = None
    for item in history.get("files", []):
        record = item.get("cancelled_rekey")
        if record is None or _raw(record["operation_id"]).hex() != plan["operation_id"]:
            continue
        keys = item["keys"]
        version = _hex(_raw(item["version"]).hex(), 32)
        _require(
            found is None
            and version != plan["expected_file_id"]
            and _raw(record["source_file_id"]).hex() == plan["expected_file_id"]
            and _raw(keys["file_id"]).hex() == version
            and keys["file_wrapping_key_id"] == plan["file_key_id"]
            and keys["field_wrapping_key_id"] == plan["field_key_id"],
            "cancelled generation identity changed",
        )
        found = version
    return found


def _cancelled_generation(
    table, plan, secret, pin_active, pin_predecessor, *, deadline=None
):
    """Verify the signed cancellation and physical removal without repeating cleanup."""
    with _active_inventory(
        table,
        plan["expected_file_id"],
        secret,
        pin_active=pin_active,
        deadline=deadline,
    ) as (active, files, policy, _):
        version = _cancelled_version(policy, plan)
        if version is not None:
            matches = [f for f in files if f["version"] == version]
            _require(
                len(matches) == 1
                and matches[0]["role"] == "cancelled"
                and matches[0]["presence"] == "missing",
                "cancelled generation cleanup unverified",
            )
            # An acknowledged cleanup must remain true through SDK close and
            # fleet publication, just like an already reclaimed predecessor.
            if pin_predecessor is not None:
                pin_predecessor(policy["policy"]["table_id"], version, "missing")
        return version, active


def _raw(value):
    # Zig JSON represents valid UTF-8 byte arrays as strings.
    return value.encode() if isinstance(value, str) else bytes(value)


def _rotation_predecessor(policy, files, source_id):
    # rememberRetiredGeneration appends the actual cutover source. File
    # rewrap can leave several generations sharing its file ID, and cancelled
    # copies can follow it without changing the active file.
    history = (policy.get("retired_generations") or {}).get("files", [])
    prior = next(
        (
            item
            for item in reversed(history)
            if item.get("cancelled_rekey") is None and not item.get("cancelled_rewrap")
        ),
        None,
    )
    _require(
        prior is not None and _raw(prior["keys"]["file_id"]).hex() == source_id,
        "rotation predecessor changed",
    )
    version = None if prior["version"] is None else _raw(prior["version"]).hex()
    retained = [item for item in files if item["version"] == version]
    _require(
        len(retained) == 1 and retained[0]["role"] == "retired",
        "rotation predecessor missing or changed",
    )
    return retained[0]


def _verify_successor(
    table,
    plan,
    file_id,
    rows,
    secret,
    pin_active,
    pin_predecessor,
    *,
    require_source,
    deadline=None,
):
    _require(file_id != plan["expected_file_id"], "rotation did not publish")

    with _active_inventory(
        table, file_id, secret, pin_active=pin_active, deadline=deadline
    ) as (
        keys,
        files,
        policy,
        current,
    ):
        _require(
            _rotation_file(policy, plan, rows=rows) == file_id == current["version"],
            "published rotation successor changed",
        )
        prior = _rotation_predecessor(policy, files, plan["expected_file_id"])
        # After completion a separate retirement can remove the source.
        # Hold even its observed absence through SDK close and peer checks.
        _require(
            not require_source or prior["presence"] == "file",
            "rotation predecessor missing",
        )
        if pin_predecessor is not None:
            pin_predecessor(
                policy["policy"]["table_id"], prior["version"], prior["presence"]
            )

    for scope in ("file", "field"):
        _require(
            keys[scope + "_wrapping_key_id"] == plan[scope + "_key_id"],
            "unexpected successor key",
        )
    return keys


def _predecessor_observation(
    table, plan, secret, pin=None, *, removed=False, pin_active=None, deadline=None
):
    version = plan["version"]
    with _active_inventory(
        table,
        plan["expected_file_id"],
        secret,
        pin_active=pin_active,
        deadline=deadline,
    ) as (active, files, policy, _):
        history = policy.get("retired_generations") or {}
        matches = [item for item in files if item["version"] == version]
        _require(
            len(matches) == 1 and matches[0]["role"] == "retired", "unknown predecessor"
        )
        digest = bytes.fromhex(plan["envelope_sha256"])

        entries = [
            item
            for item in history.get("files", [])
            if (None if item["version"] is None else _raw(item["version"]).hex())
            == version
        ]
        _require(
            len(entries) == 1
            and _raw(entries[0]["keys"]["file_envelope_sha256"]) == digest,
            "predecessor digest changed",
        )
        presence = matches[0]["presence"]
        if pin is not None:
            pin(policy["policy"]["table_id"], version, presence, removed=removed)
        return presence, active


def _historical(
    table,
    plan,
    state,
    secret,
    reclaim,
    save,
    before_reclaim=None,
    pin_predecessor=None,
    pin_active=None,
    *,
    deadline=None,
):
    version = plan["version"]
    # A fleet may spend minutes opening other stores before the next
    # publication or unlink. Pin the exact generation before authenticating it.
    observation = _predecessor_observation(
        table, plan, secret, pin_predecessor, pin_active=pin_active, deadline=deadline
    )
    presence, active = observation
    state = _bind_active(state, active)
    if plan["operation"] == "retire" and state["phase"] == "complete":
        _require(presence == "missing", "retired file reappeared")
        return state
    if presence == "file":
        check_deadline(deadline)
        table.verify_retired_file(
            version, operator_secret=secret, **_native_timeout(deadline)
        )
        check_deadline(deadline)
        # A large predecessor may take much longer to authenticate than the
        # inventory read. Never certify a different generation on return.
        _require(
            _predecessor_observation(
                table, plan, secret, pin_predecessor, deadline=deadline
            )
            == observation,
            "predecessor changed during verification",
        )
    else:
        _require(reclaim and state["phase"] == "reclaiming", "missing predecessor")
    if reclaim:
        if state["phase"] == "verified":
            save(dict(state, phase="reclaiming"))
        if before_reclaim is not None:
            before_reclaim(observation)
        # The SDK checks the exact envelope digest, even for retry.
        check_deadline(deadline)
        removed = table.reclaim_retired_file(
            version,
            envelope_sha256=bytes.fromhex(plan["envelope_sha256"]),
            operator_secret=secret,
            **_native_timeout(deadline),
        )
        check_deadline(deadline)
        _require(
            _predecessor_observation(
                table,
                plan,
                secret,
                pin_predecessor,
                removed=removed is True,
                deadline=deadline,
            )
            == ("missing", active),
            "reclaim not confirmed",
        )
        # Only an interrupted unlink may resume with no file. A native
        # result contradicting preflight means the generation changed.
        _require(
            removed is (presence == "file"),
            "reclaim outcome changed after approval",
        )
        return dict(state, phase="complete")
    return dict(
        state, phase="verified" if plan["operation"] == "retire" else "complete"
    )


def _checkpoint_scope(path, directory=None):
    # Atomic publication changes the file inode on every step. Bind the
    # persistent lock domain and the slot within it, including the first
    # approval made before the checkpoint exists.
    path = Path(path)
    info = path.parent.stat() if directory is None else os.fstat(directory)
    return canonical_json_sha256(
        [info.st_dev, info.st_ino, os.fsencode(path.name).hex()]
    )


def _initial(plan, kind, store, *, checkpoint):
    initial = dict(
        version=1,
        operation=kind,
        phase="planned",
        plan_sha256=canonical_json_sha256(plan),
    )
    if store is not None:
        initial["store"] = canonical_json_sha256(store)
    if checkpoint is not None:
        initial["checkpoint_location_sha256"] = _checkpoint_scope(checkpoint)
    return initial


def completed_retirement(plan, checkpoint, *, operator_secret, store) -> str:
    """Authenticate a local reclaim receipt. The caller checks live inventory separately."""
    kind = _validate(plan)
    _require(kind == "retire", "expected retirement plan")
    _require(store, "missing lifecycle store binding")
    _require(
        isinstance(operator_secret, bytes) and len(operator_secret) == 32,
        "invalid operator secret",
    )
    # Evidence may move to the inventory host after completion. It cannot
    # authorize a new step without the original lock directory and filename.
    initial = _initial(plan, kind, store, checkpoint=None)
    # A visible rename can precede the writer's directory sync. Exclude
    # publication and confirm durability before crediting a missing file.
    path = Path(checkpoint)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_SH | fcntl.LOCK_NB)
        state = _load(path, operator_secret, initial, directory=directory)
    finally:
        os.close(directory)
    _require(
        state["version"] == initial["version"]
        and state["operation"] == kind
        and state["phase"] == "complete",
        "missing completed retirement",
    )
    return state["plan_sha256"]


def _require_verifiable_phase(kind, phase):
    _require(
        phase == "complete"
        or (phase == "verified" and kind == "retire")
        or (phase == "cancelled" and kind in ("migrate", "rotate", "rewrap", "retire")),
        "invalid verification phase",
    )


def action_preview(progress, *, cancel, reclaim, copy_file_id=None):
    """Bind an exceptional action to its preview without persisting it as progress."""
    # A verified retirement can be rechecked or reclaimed at the same cursor.
    # A rotation page can likewise be resumed or cancelled. Never let approval
    # for one command authorize the other.
    if cancel or reclaim:
        preview = dict(progress, requested_action="cancel" if cancel else "reclaim")
        if copy_file_id is not None:
            preview["requested_copy_file_id"] = copy_file_id
        return preview
    return progress


def require_expected_progress(progress, expected):
    """Match a complete dry-run result without JSON key order or numeric coercion."""
    _require(
        canonical_json_sha256(progress) == canonical_json_sha256(expected),
        "lifecycle progress differs from approved preview",
    )


def pin_for_open(
    plan,
    checkpoint,
    *,
    operator_secret,
    store,
    phase=None,
    cancel=False,
    copy_file_id=None,
    reclaim=False,
    expected_progress=None,
):
    """Authenticate existing progress before opening a store for resume or verification."""
    kind = _require_action(plan, cancel, reclaim, copy_file_id, verify_phase=phase)
    _require(store, "missing lifecycle store binding")
    _require(
        isinstance(operator_secret, bytes) and len(operator_secret) == 32,
        "invalid operator secret",
    )
    path = Path(checkpoint)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_SH | fcntl.LOCK_NB)
        pin = CheckpointPin(path)
        pin.check_directory(directory)
        initial = _initial(plan, kind, store, checkpoint=checkpoint)
        cursor = LockedCheckpoint(path, directory, operator_secret, initial)
        require_copy_intent(
            cursor.state if cursor.generation is not None else None, copy_file_id
        )
        if expected_progress is not None:
            # Match the entire preview, including plan, store and row cursor.
            # A planned receipt may already exist after a lost first reply.
            # The returned pin keeps this cut fixed until advance takes its lock.
            require_expected_progress(
                action_preview(
                    cursor.state,
                    cancel=cancel,
                    reclaim=reclaim,
                    copy_file_id=copy_file_id,
                ),
                expected_progress,
            )
        if phase is not None:
            _require(
                cursor.state["phase"] == phase, "unexpected lifecycle checkpoint phase"
            )
        else:
            _require_resume_action(cursor.state, cancel, reclaim, pin)
        pin.admit(initial, operator_secret, phase, cancel, reclaim, copy_file_id)
        return pin
    finally:
        os.close(directory)


def can_cancel(plan):
    return plan["operation"] in ("rotate", "migrate", "retire") or (
        plan["operation"] == "rewrap" and plan["scope"] == "file"
    )


def require_copy_action(plan, cancel, copy_file_id):
    if cancel and plan["operation"] == "migrate":
        _require(
            isinstance(copy_file_id, str)
            and re.fullmatch("[0-9a-f]{32}", copy_file_id)
            and copy_file_id != "00" * 16,
            "migration cancellation requires the exact --copy-file-id",
        )
    else:
        _require(copy_file_id is None, "unexpected migration copy file ID")


def require_copy_intent(progress, copy_file_id):
    if copy_file_id is None:
        return
    _require(
        progress is not None
        and progress["operation"] == "migrate"
        and progress["phase"] in ("planned", "copying", "cancelling", "cancelled")
        and progress.get("file_id", copy_file_id) == copy_file_id,
        "expected matching interrupted migration checkpoint",
    )


def _require_action(
    plan, cancel, reclaim, copy_file_id, *, verify_phase=None, dry_run=False
):
    """Validate the same request for preview, store admission and execution."""
    kind = _validate(plan)
    require_copy_action(plan, cancel, copy_file_id)
    _require(
        type(cancel) is bool and (not cancel or can_cancel(plan)),
        "invalid cancellation",
    )
    _require(
        type(reclaim) is bool and (not reclaim or (kind == "retire" and not cancel)),
        "invalid reclaim",
    )
    if verify_phase is not None:
        _require(not (dry_run or reclaim or cancel), "invalid verification phase")
        _require_verifiable_phase(kind, verify_phase)
    return kind


def _require_resume_action(state, cancel, reclaim, checkpoint_pin=None):
    phase = state["phase"]
    if state["operation"] == "retire":
        _require(
            not cancel or phase in {"verified", "cancelled"},
            "retirement cancellation requires verification before any reclaim intent",
        )
        _require(not (reclaim and phase == "cancelled"), "retirement was cancelled")
    # A fleet member may be ahead of the coordinator after any lost reply.
    # Independent terminal verification is safe. Continuing or cancelling
    # a reservation must preserve the checks on the rest of its roster.
    if phase not in {"complete", "cancelled"} and (
        phase != "verified" or cancel or reclaim
    ):
        fleet = state.get("fleet_sha256")
        _require(
            fleet is None
            or (checkpoint_pin is not None and checkpoint_pin.fleet_sha256 == fleet),
            "lifecycle member requires its original fleet",
        )
    _require(not (cancel and phase == "complete"), "cannot cancel published member")
    if state["operation"] in ("rotate", "rewrap") and phase == "staged":
        _require(not cancel, "cannot cancel a verified cutover")
    if phase in {"complete", "cancelled"}:
        return
    if reclaim:
        _require(phase in {"verified", "reclaiming"}, "verify before reclaim")
    if phase == "reclaiming":
        _require(reclaim, "explicit reclaim required to resume")
    if phase == "cancelling":
        _require(cancel, "explicit cancellation required to resume")


@contextmanager
def open_offline(
    directory, mount, options, operator_secret, check_current, *, store_pin=None
):
    """Recheck the maintenance fence before each SDK boundary and after close."""
    import antfly_embedded as af

    check_current()
    with af.open(directory, storage=af.Storage.DIRECTORY, **mount) as db:
        check_current()
        # Keep the directory handle and member locks, but finish Lite writer
        # maintenance before authenticating a generation for a receipt.
        db.configure_protected_tables(
            dict(options, offline_key_inventory=True), signing_secret=operator_secret
        )
        check_current()
        yield db
        if store_pin is not None:
            check_current()
    if store_pin is not None:
        store_pin.confirm_active_close()
    check_current()


def advance_offline(
    directory,
    mount,
    options,
    plan,
    checkpoint,
    *,
    operator_secret,
    store,
    check_current,
    checkpoint_pin=None,
    cancel=False,
    copy_file_id=None,
    reclaim=False,
    verify_phase=None,
    before_reclaim=None,
    store_pin=None,
    require_cutover_source=False,
    deadline=None,
):
    """Keep the same authority and receipt around each blocking SDK boundary."""
    check_deadline(deadline)
    plan = deepcopy(plan)
    kind = _require_action(
        plan, cancel, reclaim, copy_file_id, verify_phase=verify_phase
    )
    if checkpoint_pin is None:
        checkpoint_pin = pin_for_open(
            plan,
            checkpoint,
            phase=verify_phase,
            cancel=cancel,
            copy_file_id=copy_file_id,
            reclaim=reclaim,
            operator_secret=operator_secret,
            store=store,
        )
    _require(
        checkpoint_pin.path == Path(checkpoint), "unexpected lifecycle checkpoint path"
    )

    checkpoint_pin.check_admission(
        _initial(plan, kind, store, checkpoint=checkpoint),
        operator_secret,
        verify_phase,
        cancel,
        reclaim,
        copy_file_id,
    )

    budget = operation_control.current()
    check_plan_limits(plan, budget)

    def check_inputs():
        check_current()
        if store_pin is not None and budget is not None and not cancel:
            size = managed_cold_bytes(store_pin, plan)
            _require(
                size is None or size <= budget.max_bytes,
                "managed generation exceeds byte limit",
            )

    def pin_previous(*args, **kwargs):
        store_pin.pin_predecessor(*args, **kwargs)
        if kind in ("recover", "retire"):
            # Bound both cold files before any verification or unlink.
            check_inputs()

    def admit():
        check_deadline(deadline)
        checkpoint_pin.check(before_resume=True)
        check_inputs()
        # The authority scan can block on other mounts. Recheck the
        # receipt before crossing the SDK boundary or returning after close.
        checkpoint_pin.check(before_resume=True)
        check_deadline(deadline)

    with open_offline(
        directory, mount, options, operator_secret, admit, store_pin=store_pin
    ) as db:
        return advance(
            db,
            plan,
            checkpoint,
            operator_secret=operator_secret,
            store=store,
            check_current=check_inputs,
            checkpoint_pin=checkpoint_pin,
            cancel=cancel,
            copy_file_id=copy_file_id,
            reclaim=reclaim,
            verify_phase=verify_phase,
            before_reclaim=before_reclaim,
            pin_predecessor=pin_previous if store_pin is not None else None,
            pin_active=store_pin.pin_cold_active if store_pin is not None else None,
            pin_candidate=store_pin.pin_active if store_pin is not None else None,
            pin_reservation=store_pin.pin_rotation_reservation
            if store_pin is not None
            else None,
            pin_stage=store_pin.pin_stage if store_pin is not None else None,
            store_pin=store_pin,
            require_cutover_source=require_cutover_source,
            deadline=deadline,
        )


def advance(
    db,
    plan,
    checkpoint,
    *,
    operator_secret,
    dry_run=False,
    cancel=False,
    copy_file_id=None,
    reclaim=False,
    store=None,
    check_current=None,
    before_reclaim=None,
    verify_phase=None,
    checkpoint_pin=None,
    pin_predecessor=None,
    pin_active=None,
    pin_candidate=None,
    pin_reservation=None,
    pin_stage=None,
    store_pin=None,
    require_cutover_source=False,
    deadline=None,
):
    """Validate a plan or advance one durable step. Cancel only before publication.

    before_reclaim is a repeatable approval check. When provided, recheck the
    gate on both sides of the final intent and live inventory reads, including
    when retrying an unlink whose response was lost.

    deadline is an optional absolute monotonic cutoff. An outstanding native
    call cannot be interrupted here. If it commits after expiry, leave the last
    authenticated intent in place for the normal lost-reply resume path.
    """
    check_deadline(deadline)
    # The caller may retain and edit the plan while opening a table or
    # checking the fleet. Execute exactly the nested schema and key IDs pinned
    # by the durable intent, including across blocking native calls.
    plan = deepcopy(plan)
    kind = _require_action(
        plan, cancel, reclaim, copy_file_id, verify_phase=verify_phase, dry_run=dry_run
    )
    initial = _initial(plan, kind, store, checkpoint=checkpoint)
    if checkpoint_pin is not None and checkpoint_pin.fleet_sha256 is not None:
        # Even the first durable intent can outlive its reply to the fleet.
        initial["fleet_sha256"] = checkpoint_pin.fleet_sha256
    if dry_run and operator_secret is None:
        # A plan-only preview is valid only before the first checkpoint.
        pin = CheckpointPin(Path(checkpoint))
        _require(pin.generation is None, "operator secret required for resume preview")
        require_copy_intent(None, copy_file_id)
        _require_resume_action(initial, cancel, reclaim)
        pin.check()
        check_deadline(deadline)
        return action_preview(initial, cancel=cancel, reclaim=reclaim)
    _require(
        isinstance(operator_secret, bytes) and len(operator_secret) == 32,
        "invalid operator secret",
    )
    path = Path(checkpoint)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        lock = fcntl.LOCK_SH if dry_run else fcntl.LOCK_EX
        fcntl.flock(directory, lock | fcntl.LOCK_NB)
        if checkpoint_pin is not None:
            checkpoint_pin.check_directory(directory)
            checkpoint_pin.check_admission(
                initial,
                operator_secret,
                verify_phase,
                cancel,
                reclaim,
                copy_file_id,
                dry_run=dry_run,
            )
        cursor = LockedCheckpoint(
            path, directory, operator_secret, initial, dry_run=dry_run
        )
        state = cursor.state
        resuming = cursor.generation is not None
        if checkpoint_pin is not None:
            _require(
                checkpoint_pin.path == path
                and checkpoint_pin.generation == cursor.generation,
                "fleet member checkpoint changed before resume",
            )
        if verify_phase is not None:
            # The fleet may have spent time reopening a store. Verify the
            # checkpoint under the same lock used for any native operation.
            _require(
                state["phase"] == verify_phase, "unexpected fleet member checkpoint"
            )

        def check():
            check_deadline(deadline)
            if check_current is not None:
                check_current()
            cursor.check()
            check_deadline(deadline)

        require_copy_intent(state if resuming else None, copy_file_id)
        _require_resume_action(state, cancel, reclaim, checkpoint_pin)
        if dry_run:
            check()
            return action_preview(
                state, cancel=cancel, reclaim=reclaim, copy_file_id=copy_file_id
            )

        def save(progress):
            check()
            # The private staging file is synced before this callback. A
            # timeout during that sync must not replace the prior receipt.
            saved = cursor.save(progress, before_publish=check)
            if checkpoint_pin is not None:
                # Only the authenticated, locked publisher can move the pin.
                checkpoint_pin.generation = cursor.generation
            check()
            return saved

        def confirm_checkpoint(expected, message):
            check()
            current = _load(path, operator_secret, initial)
            _require(current == expected, message)
            # The receipt read can block. Bind the result to the same file
            # generation and live operator authority on both sides of it.
            check()

        def confirm_intent(observation):
            check()
            if before_reclaim is not None:
                before_reclaim()
                check()
            # Both fleet approval and the intent read may block. Revalidate
            # the live predecessor after both, then recheck the receipt pin
            # and operator authority before allowing the unlink.
            confirm_checkpoint(
                dict(state, phase="reclaiming"), "reclaim intent changed"
            )
            _require(
                _predecessor_observation(
                    table, plan, operator_secret, pin_predecessor, deadline=deadline
                )
                == observation,
                "predecessor changed before reclaim",
            )
            check()
            # A quorum or lease can lapse while the storage checks block.
            # Refresh approval even if an earlier unlink already committed,
            # then recheck the receipt and mounted pins before SDK dispatch.
            if before_reclaim is not None:
                before_reclaim()
                check()

        def confirm_terminal():
            # Live verification may outlast a mount or authority change.
            # Do not return a completed receipt for a replaced checkpoint.
            confirm_checkpoint(state, "terminal lifecycle checkpoint changed")
            return state

        budget = operation_control.current()
        if (
            budget is not None
            and budget.max_bytes < operation_control.MAX_BYTES
            and not cancel
        ):
            if kind == "migrate" and not resuming:
                check_source_size(pin_file(plan["source"]), budget)
            if store_pin is not None and (
                kind == "rotate" or (kind == "rewrap" and plan["scope"] == "field")
            ):
                check()
                _check_writable_size(
                    db.protected_table(plan["table"]),
                    operator_secret,
                    store_pin,
                    budget,
                )
                check()

        if kind == "migrate" and (cancel or state["phase"] == "cancelled"):
            check()
            return _cancel_copy(
                db,
                plan,
                state,
                operator_secret,
                copy_file_id,
                save,
                check,
                confirm_checkpoint,
                pin_predecessor,
                pin_stage,
                operation_id=_member_owner(state),
                standalone=True,
            )
        if kind == "rewrap":
            check()
            table = db.protected_table(plan["table"])
            owner = _member_owner(state) if plan["scope"] == "file" else None
            if state["phase"] in ("complete", "cancelled"):
                _require(
                    ("successor" in state)
                    == (owner is not None and state["phase"] == "complete"),
                    "missing file rewrap receipt",
                )
                active, published, pending, _ = _rewrap_observation(
                    table,
                    plan,
                    operator_secret,
                    pin_active,
                    pin_predecessor,
                    cancellation=state if state["phase"] == "cancelled" else None,
                    require_source=require_cutover_source,
                    operation_id=owner,
                    successor=state.get("successor"),
                    deadline=deadline,
                )
                _require(
                    not pending and published == (state["phase"] == "complete"),
                    "rewrap receipt changed",
                )
                _bind_active(state, active)
                return confirm_terminal()
            if cursor.generation is None or (cancel and state["phase"] != "cancelling"):
                # Only a durable intent can resume an in-flight native copy or
                # acknowledge publication after losing the original reply.
                _, published, pending, candidate = _rewrap_observation(
                    table,
                    plan,
                    operator_secret,
                    operation_id=owner,
                    deadline=deadline,
                )
                _require(
                    not published and (not pending or cursor.generation is not None),
                    "rewrap source changed before intent",
                )
                state = save(
                    dict(
                        state, phase="cancelling" if cancel else "planned", **candidate
                    )
                )
            confirm_checkpoint(state, "rewrap intent changed")
            if owner is not None and not cancel:
                return save(
                    _staged_file_rewrap(
                        table,
                        plan,
                        state,
                        operator_secret,
                        check,
                        save,
                        store_pin,
                        pin_active,
                        pin_predecessor,
                        deadline,
                    )
                )
            return save(
                _rewrap(
                    table,
                    plan,
                    state,
                    operator_secret,
                    cancel,
                    check,
                    pin_active,
                    pin_predecessor,
                    deadline=deadline,
                    operation_id=owner,
                )
            )
        if kind == "retire" and (cancel or state["phase"] == "cancelled"):
            # Cancellation changes only the signed phase. Recheck the exact
            # retained file and active dependencies even on a lost reply.
            check()
            table = db.protected_table(plan["table"])
            _historical(
                table,
                plan,
                state,
                operator_secret,
                False,
                save,
                pin_predecessor=pin_predecessor,
                pin_active=pin_active,
                deadline=deadline,
            )
            if state["phase"] == "cancelled":
                return confirm_terminal()
            confirm_checkpoint(state, "retirement verification changed")
            return save(dict(state, phase="cancelled"))
        if state["phase"] == "cancelled":
            check()
            table = db.protected_table(plan["table"])
            version, active = _cancelled_generation(
                table,
                plan,
                operator_secret,
                pin_active,
                pin_predecessor,
                deadline=deadline,
            )
            _require(
                version == state["cancelled_version"], "cancelled generation changed"
            )
            _bind_active(state, active)
            return confirm_terminal()
        if state["phase"] == "complete" or (
            state["phase"] == "verified" and not reclaim
        ):
            check()
            # Check current evidence without repeating a side effect, even if
            # the caller repeats the original reclaim or publication request.
            table = db.protected_table(plan["table"])
            if kind == "migrate":
                _published_migration(
                    db,
                    table,
                    plan,
                    state,
                    operator_secret,
                    pin_active,
                    deadline=deadline,
                )
            elif kind == "rotate":
                active = _verify_successor(
                    table,
                    plan,
                    state["file_id"],
                    state["rows"],
                    operator_secret,
                    pin_active,
                    pin_predecessor,
                    require_source=require_cutover_source,
                    deadline=deadline,
                )
                _bind_active(state, active)
            else:
                _historical(
                    table,
                    plan,
                    state,
                    operator_secret,
                    False,
                    save,
                    pin_predecessor=pin_predecessor,
                    pin_active=pin_active,
                    deadline=deadline,
                )
            return confirm_terminal()
        if cancel:
            check()
            # Publication can commit before the final checkpoint reaches disk.
            # Pinning cancellation then would prevent a normal retry from
            # collecting the native completion receipt.
            table = db.protected_table(plan["table"])
            keys = table.key_dependencies(
                operator_secret=operator_secret, include_descriptors=True
            )
            _require(
                keys["file_id"] == plan["expected_file_id"],
                "rotation source changed before cancellation",
            )
            if state["phase"] != "cancelling":
                if "rows" in state:
                    _require_rotation_file(
                        table,
                        plan,
                        state,
                        operator_secret,
                        cancel=True,
                        deadline=deadline,
                    )
                else:
                    candidate = _unacknowledged_successor(
                        table, plan, deadline=deadline
                    )
                    if candidate is not None:
                        state = dict(state, file_id=candidate)
                state = save(dict(state, phase="cancelling"))
        elif cursor.generation is None:
            state = save(state)
        # Initial publication and resume both sync the checkpoint directory.
        # Recheck the caller's authority after the sync, before native work.
        check()
        if kind == "migrate":
            if budget is None:
                budget = operation_control.Budget(
                    deadline if deadline is not None else time.monotonic() + 300,
                    256,
                    512 << 20,
                    operation_control.MAX_BYTES,
                    1,
                )
            result = _migrate(
                db,
                plan,
                state,
                operator_secret,
                check,
                pin_active,
                pin_stage,
                verified_deadline=deadline,
                page_budget=budget,
                resuming=resuming,
                store_pin=store_pin,
            )
        elif kind == "rotate":
            table = db.protected_table(plan["table"])
            if cancel:
                # Resume under the original intent, even if cleanup ran and
                # the caller lost its response before publishing cancellation.
                confirm_checkpoint(state, "cancellation intent changed")
            # The candidate is writable only during the native page call.
            # A caller with a single pin still observes every generation.
            if pin_candidate is None:
                pin_candidate = pin_active
            reserved = _require_rotation_file(
                table,
                plan,
                state,
                operator_secret,
                cancel=cancel,
                deadline=deadline,
                pin_candidate=pin_candidate,
                pin_reservation=pin_reservation,
                resuming=resuming,
            )
            check()
            if cancel:
                result = _cancel_rotation(
                    table,
                    plan,
                    state,
                    operator_secret,
                    pin_active,
                    pin_predecessor,
                    deadline=deadline,
                )
            elif reserved is not None and reserved[1] is not None:
                _require(
                    state["phase"] == "staged", "rotation cutover predates verification"
                )
                result = _complete_rotation(
                    table,
                    plan,
                    state,
                    operator_secret,
                    pin_active,
                    pin_predecessor,
                    *reserved,
                    deadline=deadline,
                )
            else:
                result = _rotate(
                    table,
                    plan,
                    state,
                    operator_secret,
                    pin_active,
                    pin_predecessor,
                    deadline=deadline,
                    reserved=reserved,
                    pin_candidate=pin_candidate,
                    save=save,
                    check=check,
                )
                if reserved is not None:
                    _require(
                        result["file_id"] == reserved[0], "rotation successor changed"
                    )
        else:
            table = db.protected_table(plan["table"])
            result = _historical(
                table,
                plan,
                state,
                operator_secret,
                reclaim,
                save,
                confirm_intent,
                pin_predecessor,
                pin_active,
                deadline=deadline,
            )
        return save(result)
    finally:
        os.close(directory)
