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

"""Shared invocation limits for the lifecycle controller and offline commands.

A child can narrow the caller's budget but cannot start a fresh clock. Keep
the runtime binding separate from durable progress. The latter belongs to
the authenticated operation, member or stopped-store journal.
"""

import argparse
import json
import math
import os
import select
import signal
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

from .evidence import VerificationError, remaining_seconds

MAX_VERIFIERS = 8
MAX_BYTES = 2**63 - 1
DEFAULT_SECONDS = 300
_current = ContextVar("antfly_operation_limits", default=None)
_interrupted = ContextVar("antfly_operation_stop", default=None)


def _integer(value, minimum, maximum):
    return type(value) is int and minimum <= value <= maximum


def validate_limits(limits):
    if not (
        type(limits) is dict
        and set(limits) == {"max_rows", "memory_bytes", "max_bytes", "concurrency"}
        and _integer(limits["max_rows"], 1, 256)
        and _integer(limits["memory_bytes"], 4 << 20, 1 << 50)
        and _integer(limits["max_bytes"], 1, MAX_BYTES)
        and _integer(limits["concurrency"], 1, MAX_VERIFIERS)
    ):
        raise ValueError("invalid maintenance limits")


def check_interrupted():
    check = _interrupted.get()
    if check is not None:
        check()


@contextmanager
def interrupt_checks():
    """Observe a stop request at a safe boundary, never halfway through a sync."""
    if _interrupted.get() is not None:
        yield _interrupted.get()
        return

    interrupted = False

    def stop(_signal, _frame):
        nonlocal interrupted
        interrupted = True

    def check():
        if interrupted:
            raise InterruptedError("operation interrupted")

    previous = {}
    token = _interrupted.set(check)
    try:
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, signal.SIGTERM):
                handler = signal.getsignal(signum)
                if handler is not None:
                    signal.signal(signum, stop)
                    previous[signum] = handler
        yield check
    finally:
        _interrupted.reset(token)
        for signum, handler in previous.items():
            signal.signal(signum, handler)


@contextmanager
def checkpoint_publication():
    """Finish reporting a committed prefix before honoring a stop request.

    The caller invokes begin immediately before the atomic rename. Deadline,
    generation and evidence checks still apply throughout publication.
    """
    with interrupt_checks() as stop:
        token = None

        def begin():
            nonlocal token
            stop()
            token = _interrupted.set(None)

        try:
            yield begin
        finally:
            if token is not None:
                _interrupted.reset(token)
    # Restore the caller's handlers before checking the latched signal.
    # A failed sync or verification takes precedence over cancellation.
    stop()


@dataclass(frozen=True)
class Budget:
    deadline: float
    max_rows: int
    memory_bytes: int
    max_bytes: int
    concurrency: int
    disposable_readers: bool = False

    def check(self):
        check_interrupted()
        remaining_seconds(self.deadline)

    def limit(self, name, value):
        ceiling = getattr(self, name)
        return ceiling if value is None else min(ceiling, value)

    def after_reserving(self, occupied):
        """Share available byte capacity with already pinned fleet members."""
        if not _integer(occupied, 0, self.max_bytes - 1):
            raise ValueError("managed fleet exceeds byte limit")
        return admitted(
            self.deadline,
            dict(
                max_bytes=self.max_bytes - occupied,
                max_rows=self.max_rows,
                memory_bytes=self.memory_bytes,
                concurrency=self.concurrency,
            ),
        )


def current():
    return _current.get()


def check():
    """Stop at a safe boundary, including inside a nested worker."""
    if budget := current():
        budget.check()
    else:
        check_interrupted()


def request_timeout(seconds=None, deadline=None):
    """Recompute the caller's remaining allowance, optionally capped per request."""
    check_interrupted()
    if budget := current():
        deadline = budget.limit("deadline", deadline)
    if seconds is None:
        if deadline is None:
            raise ValueError("missing request deadline")
        return remaining_seconds(deadline)
    return seconds if deadline is None else min(seconds, remaining_seconds(deadline))


def metadata_limit(limit=None):
    """Leave room for the decoded document, generation pins and native reports."""
    if budget := current():
        budget.check()
        maximum = budget.memory_bytes // 16
        return maximum if limit is None else min(limit, maximum)
    return limit


def read_stream(descriptor, deadline, limit, *, oversized, check_current=None):
    """Read one complete controller message, including EOF, within this turn."""
    if os.isatty(descriptor):
        raise ValueError("expected non-interactive operation input")
    if budget := current():
        deadline = budget.limit("deadline", deadline)

    def remaining():
        check_interrupted()
        if check_current is not None:
            check_current()
        return remaining_seconds(deadline)

    poll = select.poll()
    poll.register(descriptor, select.POLLIN)
    data = bytearray()
    while True:
        # Python retries poll after a handled signal. Keep checking even
        # if a stalled producer sent a complete JSON value but no EOF.
        timeout = math.ceil(min(remaining(), 0.25) * 1000)
        if not poll.poll(timeout):
            continue
        remaining()
        chunk = os.read(descriptor, min(65536, limit + 1 - len(data)))
        if not chunk:
            return data
        if len(data) + len(chunk) > limit:
            raise ValueError(oversized)
        data.extend(chunk)


class ReportTooLarge(VerificationError):
    """An operator receipt or authenticated observation cannot fit this turn."""


def report_chunks(report, limit, *, sort_keys=False, separators=None):
    """Bound the size before copying large strings, then charge exact JSON bytes."""
    # JSONEncoder can return a whole string as one token. Reserve each
    # container, separator, value and key before invoking the encoder.
    visited = 0

    def preflight(item, remaining):
        nonlocal visited
        visited += 1
        if visited % 256 == 0:
            check()
        if isinstance(item, str):
            remaining -= len(item) + 2
            # One non-BMP character can expand to twelve ASCII bytes. Avoid
            # allocating a single oversized token just to discover that.
            if 0 <= remaining < 11 * len(item):
                for offset in range(0, len(item), 2048):
                    check()
                    part = item[offset : offset + 2048]
                    remaining -= len(json.dumps(part)) - len(part) - 2
                    if remaining < 0:
                        break
        elif isinstance(item, (list, tuple, dict)):
            remaining -= 2 + max(0, len(item) - 1)
            if isinstance(item, dict):
                remaining -= len(item)
                for key, value in item.items():
                    remaining = preflight(key, remaining)
                    remaining = preflight(value, remaining)
            else:
                for child in item:
                    remaining = preflight(child, remaining)
        else:
            remaining -= 1
        if remaining < 0:
            raise ReportTooLarge("operation report exceeds memory budget")
        return remaining

    try:
        preflight(report, limit)
        encoder = json.JSONEncoder(
            allow_nan=False, sort_keys=sort_keys, separators=separators
        )
        for index, chunk in enumerate(encoder.iterencode(report)):
            if index % 256 == 0:
                check()
            limit -= len(chunk)
            if limit < 0:
                raise ReportTooLarge("operation report exceeds memory budget")
            yield chunk
    except RecursionError as exc:
        raise ReportTooLarge("invalid report nesting") from exc


def encode_report(report, *, limit=None):
    """Check the complete receipt before exposing any successful output."""
    budget = current()
    if budget is None:
        raise ValueError("missing report budget")
    budget.check()
    available = budget.memory_bytes // 8
    if limit is not None:
        available = min(available, limit)
    # JSONEncoder emits ASCII by default. Leave space for the trailing
    # newline and the independent copy used by the caller's text stream.
    data = bytearray()
    for chunk in report_chunks(report, available - 1, sort_keys=True):
        data.extend(chunk.encode("ascii"))
    encoded = data.decode("ascii")
    budget.check()
    return encoded


class InventoryInputs:
    """Reserve each retained name once, including shared blobs and envelopes."""

    def __init__(self, budget):
        self.remaining = budget.max_bytes
        self.names = {}
        self.workspace = budget.memory_bytes // 4

    def reserve(self, path, size):
        name = os.fsencode(os.path.abspath(path))
        if name in self.names:
            if self.names[name] != size:
                raise VerificationError("retained source changed during inventory")
            return
        if not _integer(size, 0, self.remaining):
            raise VerificationError("retained inputs exceed byte budget")
        self.workspace -= len(name) + 256
        if self.workspace < 0:
            raise VerificationError("retained names exceed memory budget")
        self.names[name] = size
        self.remaining -= size


def reserve_input(args, path, size):
    """Only a complete inventory owns a shared file allowance."""
    check()
    if inputs := getattr(args, "inventory_inputs", None):
        inputs.reserve(path, size)


def _budget(deadline, limits, *, disposable_readers=False):
    validate_limits(limits)
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError("invalid deadline")
    parent = current()
    if parent is not None and (
        parent.deadline < deadline
        or any(getattr(parent, k) < v for k, v in limits.items())
    ):
        raise ValueError("child operation exceeds parent limits")
    if parent is not None:
        disposable_readers = disposable_readers or parent.disposable_readers
    budget = Budget(deadline, **limits, disposable_readers=disposable_readers)
    budget.check()
    return budget


@contextmanager
def admitted(deadline, limits, *, disposable_readers=False, cancelled=None):
    """Bind one controller turn to the same limits through all helper calls."""
    budget = _budget(deadline, limits, disposable_readers=disposable_readers)
    token = _current.set(budget)
    stop = None
    try:
        if cancelled is not None:
            parent = _interrupted.get()

            def check_stop():
                if parent is not None:
                    parent()
                if cancelled():
                    raise InterruptedError("operation withdrawn")

            stop = _interrupted.set(check_stop)
            budget.check()
        yield budget
        budget.check()
    finally:
        if stop is not None:
            _interrupted.reset(stop)
        _current.reset(token)


def add_limits(parser, *, rows=True, worker=False):
    """The command's own batch argument can narrow the same row allowance."""
    if rows:
        parser.add_argument("--max-rows", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--max-bytes", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--memory-bytes", type=int, default=argparse.SUPPRESS)
    if worker:
        # Only forwarded to a child on the same host. A relative timeout
        # would start again after Python startup and staging.
        parser.add_argument(
            "--controller-deadline",
            type=float,
            help=argparse.SUPPRESS,
            default=argparse.SUPPRESS,
        )


def worker_arguments(ctx=None, *, deadline=None):
    """Carry the current member's remaining limits across a process boundary."""
    if ctx is None:
        ctx = current()
    if ctx is not None:
        deadline = ctx.deadline if deadline is None else min(deadline, ctx.deadline)
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError("missing worker deadline")
    arguments = ["--controller-deadline", repr(deadline)]
    if ctx is not None:
        _budget(
            deadline,
            dict(
                max_rows=ctx.max_rows,
                max_bytes=ctx.max_bytes,
                memory_bytes=ctx.memory_bytes,
                concurrency=1,
            ),
        )
        arguments.extend(
            [
                "--max-rows",
                str(ctx.max_rows),
                "--max-bytes",
                str(ctx.max_bytes),
                "--memory-bytes",
                str(ctx.memory_bytes),
            ]
        )
    return arguments


def worker_turn(arguments):
    """Parse only the trailing control arguments of an internal SDK worker."""
    parser = argparse.ArgumentParser(allow_abbrev=False, add_help=False)
    add_limits(parser, worker=True)
    args = parser.parse_args(arguments)
    if not hasattr(args, "controller_deadline"):
        raise ValueError("missing worker deadline")
    return offline(args)


@contextmanager
def offline(args, *, deadline=None, memory_bytes=None, disposable_readers=False):
    """Use the parent turn for internal leaves and one budget for a direct CLI."""
    parent = current()
    if hasattr(args, "controller_deadline"):
        cutoff = args.controller_deadline
        if type(cutoff) not in (int, float) or not math.isfinite(cutoff):
            raise ValueError("invalid worker deadline")
        deadline = cutoff if deadline is None else min(deadline, cutoff)
    if deadline is None:
        deadline = (
            parent.deadline
            if parent is not None
            else time.monotonic() + DEFAULT_SECONDS
        )
    if memory_bytes is None:
        memory_bytes = parent.memory_bytes if parent is not None else 512 << 20
    limits = dict(
        max_rows=getattr(args, "max_rows", parent.max_rows if parent else 256),
        max_bytes=getattr(args, "max_bytes", parent.max_bytes if parent else MAX_BYTES),
        memory_bytes=getattr(args, "memory_bytes", memory_bytes),
        concurrency=1,
    )
    with (
        interrupt_checks(),
        admitted(deadline, limits, disposable_readers=disposable_readers) as budget,
    ):
        yield budget
