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

"""Advance or inspect an authenticated Antfly encryption operation.

The operator provides a private, stable state directory and a controller
secret separate from the keys used to open the database. A command runs
one safe turn unless a bounded number is requested. No recovery service,
cloud client or background job is started by this command.
"""

import argparse
import json
import math
import os
import select
import signal
import sys
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from managed_lifecycle import read_secret
from recovery import operations
from recovery.authority import pin_file, read_bytes
from recovery.evidence import remaining_seconds, unique_fields
from recovery.generations import current_generations
from recovery.operations import require


# The operator and the dispatcher consume one closed set of capabilities.
# Keep optional native and provider imports out of discovery and status.
def _local(plan, checkpoint):
    spec = plan["spec"]
    if "members" in spec:
        from recovery.operation_fleet import FleetAdapter

        return FleetAdapter(plan, checkpoint)
    if plan["operation"] == "restore":
        from recovery.operation_restore import RestoreAdapter

        return RestoreAdapter(spec)
    from recovery.operation_managed import ADAPTERS

    return ADAPTERS[plan["operation"]](spec, checkpoint)


def _inventory(plan, _checkpoint):
    from recovery.operation_retirement import InventoryAdapter

    return InventoryAdapter(plan)


def _archive(plan, checkpoint):
    from recovery.operation_archive import ArchiveAdapter

    return ArchiveAdapter(plan, checkpoint)


def _detached(plan, checkpoint):
    from recovery.operation_detached import DetachedAdapter

    return DetachedAdapter(plan, checkpoint)


def _detached_recovery(plan, checkpoint):
    from recovery.operation_voter_recovery import VoterRecoveryAdapter

    return VoterRecoveryAdapter(plan, checkpoint)


def _replica(plan, _checkpoint):
    from recovery.operation_replica import ReplicaRestoreAdapter

    return ReplicaRestoreAdapter(plan)


def _rotation(plan, _checkpoint):
    from recovery.operation_rotation import ManagedReplicaRotationAdapter

    return ManagedReplicaRotationAdapter(plan)


def _voter(plan, _checkpoint):
    from recovery.operation_voter import VoterRewrapAdapter

    return VoterRewrapAdapter(plan["backend"], plan["spec"], limits=plan["limits"])


def _retirement(plan, _checkpoint):
    from recovery.operation_retirement import RetirementAdapter

    return RetirementAdapter(plan)


def _standby_restore(plan, _checkpoint):
    from recovery.operation_standby_restore import StandbyRestoreAdapter

    return StandbyRestoreAdapter(plan)


def _standby_rewrap(plan, _checkpoint):
    from recovery.operation_standby_rewrap import StandbyRewrapAdapter

    return StandbyRewrapAdapter(plan["spec"])


def _standby_recovery(plan, _checkpoint):
    from recovery.operation_standby import StandbyRecoveryAdapter

    return StandbyRecoveryAdapter(plan["spec"])


@dataclass(frozen=True)
class Capability:
    scope: str
    factory: Callable
    cold_rejoin: bool = False
    cohort: bool = False
    # A scope which changes the physical ownership boundary must be
    # explicitly selected in the authenticated spec. Never infer it from
    # paths, optional fields or the outcome of opening another adapter.
    explicit: bool = False

    @property
    def selector(self):
        return self.scope if self.explicit else ""


def _capabilities():
    yield "local", "reconcile", Capability("retained_inventory", _inventory)
    local = Capability("managed_table", _local, cohort=True)
    yield "local", "restore", Capability("managed_directory", _local, cohort=True)
    for operation in ("migrate", "rewrap", "rotate", "recover", "retire"):
        yield "local", operation, local
    for operation in ("rewrap", "rotate"):
        yield (
            "local",
            operation,
            Capability("portable_archive", _archive, explicit=True),
        )
    for backend in ("raft", "quepaxa"):
        yield backend, "rewrap", Capability("detached_voter", _detached, explicit=True)
        yield (
            backend,
            "recover",
            Capability("detached_voter", _detached_recovery, explicit=True),
        )
        for operation in ("migrate", "restore"):
            yield backend, operation, Capability("portable_table", _replica, True)
        yield backend, "rewrap", Capability("stopped_voter", _voter, True)
        yield backend, "rotate", Capability("managed_replica", _rotation, True)
    for backend in ("raft", "quepaxa", "hot_standby"):
        yield backend, "retire", Capability("retained_dependencies", _retirement)
    for operation in ("migrate", "restore"):
        yield (
            "hot_standby",
            operation,
            Capability("pre_seed_table", _standby_restore, True),
        )
    yield "hot_standby", "recover", Capability("retained_seed", _standby_recovery)
    yield "hot_standby", "rewrap", Capability("stopped_node", _standby_rewrap, True)


def _routes():
    routes = {}
    for backend, operation, cap in _capabilities():
        key = backend, operation, cap.selector
        require(key not in routes, "ambiguous operation capability")
        routes[key] = cap
    return routes


ROUTES = _routes()


def capabilities():
    return dict(
        version=1,
        phases=list(operations.PHASES),
        actions=list(operations.ACTIONS),
        terminal=list(operations.TERMINAL),
        gates=list(operations.GATES),
        capabilities=[
            dict(
                backend=backend,
                operation=operation,
                scope=cap.scope,
                spec_scope=cap.selector or None,
                cold_rejoin=cap.cold_rejoin,
                cohort=cap.cohort,
            )
            for (backend, operation, _), cap in sorted(ROUTES.items())
        ],
    )


def _capability(plan):
    spec = plan["spec"]
    require(type(spec) is dict, "unsupported operation scope")
    selector = spec.get("scope", "")
    require(
        type(selector) is str and ("scope" not in spec or selector),
        "unsupported operation scope",
    )
    route = ROUTES.get((plan["backend"], plan["operation"], selector))
    require(route is not None, "unsupported replication capability or operation scope")
    require(route.cohort or "members" not in spec, "unsupported operation scope")
    return route


def implementation(plan, checkpoint):
    return _capability(plan).factory(plan, checkpoint)


_MAX_PLAN_BYTES = 1024 * 1024


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse's default diagnostics may echo paths and raw option values.
        raise ValueError("invalid operation arguments")


@contextmanager
def _interrupt_checks():
    """Let an in-flight publication finish before observing a stop request."""
    interrupted = False

    def stop(_signal, _frame):
        nonlocal interrupted
        interrupted = True

    def check():
        if interrupted:
            raise InterruptedError("operation interrupted")

    previous = {}
    try:
        # Embedded callers may invoke main from a worker thread. Only the
        # main thread can temporarily replace process signal handlers.
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, signal.SIGTERM):
                handler = signal.getsignal(signum)
                if handler is not None:
                    signal.signal(signum, stop)
                    previous[signum] = handler
        yield check
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def _streamed_plan(descriptor, deadline, check_interrupted=lambda: None):
    """Read one bounded plan from a private pipe under the invocation deadline."""
    require(not os.isatty(descriptor), "expected non-interactive plan input")
    poll = select.poll()
    poll.register(descriptor, select.POLLIN)
    data = bytearray()
    while True:
        # Drain a final partial write before accepting EOF. A producer which
        # still holds the pipe open must not outlive the controller deadline.
        # Python retries poll when a signal handler returns normally. Give
        # a blocked producer a bounded interval between cancellation checks.
        check_interrupted()
        timeout = math.ceil(min(remaining_seconds(deadline), 0.25) * 1000)
        if not poll.poll(timeout):
            continue
        check_interrupted()
        remaining_seconds(deadline)
        chunk = os.read(descriptor, min(65536, _MAX_PLAN_BYTES + 1 - len(data)))
        if not chunk:
            return data
        data.extend(chunk)
        require(len(data) <= _MAX_PLAN_BYTES, "plan exceeds size limit")


def run(argv=None, *, check_interrupted=lambda: None):
    parser = _Parser(description=__doc__)
    parser.add_argument("action", choices=(*operations.ACTIONS, "capabilities"))
    parser.add_argument("--plan", type=Path, help="plan file, or - for a private pipe")
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--controller-secret-file", type=Path)
    parser.add_argument("--timeout-seconds", type=float, default=60)
    parser.add_argument("--max-turns", type=int, default=1)
    parser.add_argument(
        "--if-match",
        help="require this checkpoint_sha256 from the previous observation",
    )
    parser.add_argument(
        "--retirement-approval",
        help="confirm required_approval for the verified predecessor, cohort or dependency audit",
    )
    args = parser.parse_args(argv)
    check_interrupted()
    if args.action == "capabilities":
        return capabilities()
    if None in (args.plan, args.state_dir, args.controller_secret_file):
        parser.error("--plan, --state-dir and --controller-secret-file are required")
    require(
        math.isfinite(args.timeout_seconds) and args.timeout_seconds > 0,
        "invalid operation timeout",
    )
    require(
        1 <= args.max_turns <= 1024
        and (args.action == "advance" or args.max_turns == 1),
        "invalid turn limit",
    )
    deadline = time.monotonic() + args.timeout_seconds
    operator_pin = pin_file(args.controller_secret_file)
    # The plan is a snapshot at EOF. Every retry must still match the
    # canonical digest in the authenticated operation journal.
    plan_pin = () if args.plan == Path("-") else pin_file(args.plan)
    raw = (
        read_bytes(plan_pin, limit=_MAX_PLAN_BYTES)
        if plan_pin
        else _streamed_plan(sys.stdin.fileno(), deadline, check_interrupted)
    )
    check_interrupted()
    remaining_seconds(deadline)
    plan = json.loads(raw, object_pairs_hook=unique_fields)
    del raw
    operations.validate_plan(plan)
    operator = read_secret(args.controller_secret_file)
    path = args.state_dir / (plan["operation_id"] + ".json")

    def current():
        check_interrupted()
        require(
            current_generations([*plan_pin, *operator_pin]), "control input changed"
        )

    current()
    capability = _capability(plan)
    adapter = None

    def load_adapter():
        # Status, pause and resume on an unfinished operation only need the
        # controller secret, plan and authenticated checkpoint. Reuse an
        # adapter across bounded turns, with fresh admission on every turn.
        nonlocal adapter
        if adapter is None:
            adapter = capability.factory(plan, path)
        return adapter

    expected = args.if_match
    for _ in range(args.max_turns):
        observed = operations.run(
            plan,
            path,
            operator_secret=operator,
            adapter_factory=load_adapter,
            action=args.action,
            deadline=deadline,
            check_current=current,
            expected=expected,
            approval=args.retirement_approval,
        )
        expected = observed["checkpoint_sha256"]
        gate = observed["wait_for"]
        if observed["finished"] or (
            gate is not None
            and not (
                gate == "retirement_approval"
                and observed["required_approval"] == args.retirement_approval
            )
        ):
            break
    current()
    return observed


def main(argv=None):
    with _interrupt_checks() as check:
        try:
            report = run(argv, check_interrupted=check)
        except operations.OperationFailed as failure:
            print(json.dumps(failure.report, sort_keys=True, allow_nan=False))
            return 1
        except Exception as exc:
            # Setup and revalidation can fail outside a claimed turn. Give
            # the operator an invocation error without inventing a receipt
            # or exporting private paths, provider errors or input values.
            error = operations._error(exc)
            print(json.dumps(dict(version=1, error=error, finished=False)))
            return 1
        print(json.dumps(report, sort_keys=True, allow_nan=False))
        return 0


if __name__ == "__main__":
    sys.exit(main())
