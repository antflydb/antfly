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
import math
import signal
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

from .evidence import remaining_seconds

MAX_VERIFIERS = 8
MAX_BYTES = 2**63 - 1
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


@dataclass(frozen=True)
class Budget:
    deadline: float
    max_rows: int
    memory_bytes: int
    max_bytes: int
    concurrency: int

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


def metadata_limit(limit=None):
    """Leave room for the decoded document, generation pins and native reports."""
    if budget := current():
        budget.check()
        maximum = budget.memory_bytes // 16
        return maximum if limit is None else min(limit, maximum)
    return limit


@contextmanager
def admitted(deadline, limits):
    """Bind one controller turn to the same limits through all helper calls."""
    validate_limits(limits)
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError("invalid deadline")
    parent = current()
    if parent is not None and (
        parent.deadline < deadline
        or any(getattr(parent, k) < v for k, v in limits.items())
    ):
        raise ValueError("child operation exceeds parent limits")
    budget = Budget(deadline, **limits)
    budget.check()
    token = _current.set(budget)
    try:
        yield budget
        budget.check()
    finally:
        _current.reset(token)


def add_limits(parser, *, rows=True):
    """The command's own batch argument can narrow the same row allowance."""
    if rows:
        parser.add_argument("--max-rows", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--max-bytes", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--memory-bytes", type=int, default=argparse.SUPPRESS)


@contextmanager
def offline(args, *, deadline=None, memory_bytes=None):
    """Use the parent turn for internal leaves and one budget for a direct CLI."""
    parent = current()
    if deadline is None:
        deadline = parent.deadline if parent is not None else time.monotonic() + 300
    if memory_bytes is None:
        memory_bytes = parent.memory_bytes if parent is not None else 512 << 20
    limits = dict(
        max_rows=getattr(args, "max_rows", parent.max_rows if parent else 256),
        max_bytes=getattr(args, "max_bytes", parent.max_bytes if parent else MAX_BYTES),
        memory_bytes=getattr(args, "memory_bytes", memory_bytes),
        concurrency=1,
    )
    with interrupt_checks(), admitted(deadline, limits) as budget:
        yield budget
