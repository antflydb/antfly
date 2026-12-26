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

"""Collect committed Raft placements from independently addressed voters."""

from copy import deepcopy
import json
import math
import time

from .evidence import unique_fields
from .replica_roster import (
    validate_raft_stage,
    validate_raft_outage,
    raft_outage_placements,
    validate_raft_exit,
    raft_committed_placements,
    raft_handoff_placements,
    _check_raft_position,
    _decode_raft_report,
)


ENDPOINT = "/internal/v1/raft/committed-placement-v1"
MAX_REPLY_BYTES = 64 * 1024
# Match the pinned input bound of verify_raft_placement.py.
MAX_CAPTURE_BYTES = 2 * 1024 * 1024


class PlacementBusy(Exception):
    """The contacted voter explicitly reported temporary placement unavailability."""


def collect(stage, request, *, timeout=30.0, clock=time.monotonic, sleep=time.sleep):
    """Return the original decoded reports, in numeric group and voter order.

    request(node_id, method, path, body, *, timeout, max_bytes) must address
    the approved voter directly, enforce authentication and a successful
    response, and bound its read by the remaining seconds and byte budget.
    Raise PlacementBusy only for an authenticated busy response. Each retry
    starts over at the first voter with the same stage and remaining deadline.
    Both body and response are UTF-8 JSON bytes. The caller pins the returned
    list separately from the approved stage for replay.
    """
    return _collect(stage, request, timeout, clock, sleep, after_exit=False)


def collect_during_restart(
    stage, request, *, offline, timeout=30.0, clock=time.monotonic, sleep=time.sleep
):
    """Read every survivor while a single joint voter is stopped."""
    if type(offline) is not int:
        raise ValueError("expected a numeric restarting voter")
    return _collect(
        stage, request, timeout, clock, sleep, after_exit=False, offline=offline
    )


def collect_after_exit(
    stages, request, *, timeout=30.0, clock=time.monotonic, sleep=time.sleep
):
    """Return [joint_rows, stable_rows] for one approved joint exit.

    Use the same direct request callback as collect. Read stable voters first
    so every historical query names the exact exit entry. A busy voter
    invalidates both observations and requires a new stable read.
    """
    return _collect(stages, request, timeout, clock, sleep, after_exit=True)


def _collect(stage, request, timeout, clock, sleep, *, after_exit, offline=None):
    if type(timeout) not in (int, float) or not 0 < timeout < math.inf:
        raise ValueError("expected a finite positive Raft collection timeout")
    start = clock()

    def remaining():
        elapsed = clock() - start
        if not 0 <= elapsed < timeout:
            raise TimeoutError("Raft placement collection exceeded its deadline")
        return timeout - elapsed

    # Freeze all routes and generations before the first blocking callback.
    approved = deepcopy(stage)
    if after_exit:
        changed = validate_raft_exit(approved)
    elif offline is not None:
        validate_raft_outage(approved, offline)
    else:
        validate_raft_stage(approved)

    delay = 0.05
    retries = 10
    while True:
        try:
            if not after_exit:
                return _collect_round(approved, request, remaining, offline=offline)
            return _collect_pair(approved, request, remaining, changed)
        except PlacementBusy:
            left = remaining()
            if not retries:
                raise
            if left <= delay:
                raise TimeoutError("insufficient time for Raft placement retry")
        # Drop the failed round, including any large replies, before sleeping.
        sleep(delay)
        delay = min(1.0, 2 * delay)
        retries -= 1


def _collect_pair(approved, request, remaining, changed):
    joint, stable = approved
    current = _collect_round(stable, request, remaining)
    previous = _collect_round(
        joint, request, remaining, changed=changed, current=current
    )
    captures = [previous, current]
    raft_handoff_placements(captures, approved)
    remaining()
    return captures


def _collect_round(
    approved, request, remaining, *, changed=None, current=None, offline=None
):
    rows = []
    budget = MAX_CAPTURE_BYTES - 2  # JSON array brackets
    prior_to_exit = None
    if current is not None:
        # The stable round was already reconciled. Its membership index is
        # unanimous, and unchanged groups can use those same observations.
        prior_to_exit = next(
            row["membership_index"] for row in current if row["group_id"] == changed
        )
        rows = [deepcopy(row) for row in current if row["group_id"] != changed]
        budget = MAX_CAPTURE_BYTES - len(json.dumps([rows, current]))
    generations = approved["placement"]["generations"]
    for group in sorted(map(int, generations)):
        if current is not None and group != changed:
            continue
        config = approved["groups"][str(group)]
        outgoing = config.get("outgoing", {}).get("voters", [])
        membership = None
        # Validated generation keys are the complete incoming/outgoing union.
        for node in sorted(map(int, generations[str(group)])):
            if node == offline:
                continue
            target = {"group_id": group, "node_id": node}
            if prior_to_exit is not None:
                target["prior_to_exit"] = prior_to_exit
            if rows:
                budget -= 2  # JSON array separator
            limit = min(budget, MAX_REPLY_BYTES)
            if limit <= 0:
                raise ValueError("oversized Raft placement capture")
            raw = request(
                node,
                "POST",
                ENDPOINT,
                json.dumps(target, separators=(",", ":")).encode(),
                timeout=remaining(),
                max_bytes=limit,
            )
            remaining()
            if not isinstance(raw, bytes) or not 0 < len(raw) <= limit:
                raise ValueError("invalid or oversized Raft placement response")
            try:
                row = json.loads(raw.decode(), object_pairs_hook=unique_fields)
            except RecursionError as exc:
                raise ValueError("invalid nested Raft placement response") from exc
            if (
                not isinstance(row, dict)
                or row.get("group_id") != group
                or row.get("node_id") != node
            ):
                raise ValueError("Raft response differs from requested group or voter")
            # Reject an invalid vote before another voter can report busy
            # and cause the round to be discarded without full reconciliation.
            try:
                group_id, node_id, report = _decode_raft_report(row)
                generation = report["generation"]
                if (
                    type(generation) is not int
                    or generation != generations[group_id][node_id]
                ):
                    raise ValueError("invalid relocation generation")
                membership = _check_raft_position(
                    report, config["voters"], outgoing, membership
                )
                if (
                    prior_to_exit is not None
                    and report["applied_index"] >= prior_to_exit
                ):
                    raise ValueError("Raft joint observation reaches the exit entry")
            except ValueError as exc:
                raise ValueError(
                    "Raft placement differs from approved voter or group progress"
                ) from exc
            # Compact wire JSON can expand when saved by the caller.
            budget -= max(len(raw), len(json.dumps(row)))
            if budget < 0:
                raise ValueError("oversized Raft placement capture")
            rows.append(row)
    if current is not None:
        rows.sort(key=lambda row: (row["group_id"], row["node_id"]))
    if offline is None:
        raft_committed_placements(rows, approved)
    else:
        raft_outage_placements(rows, approved, offline=offline)
    remaining()
    return rows
