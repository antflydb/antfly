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

"""Collect a single committed Raft placement from independently addressed voters."""

from copy import deepcopy
import json
import math
import time

from .evidence import unique_fields
from .replica_roster import _validate_placement, raft_committed_placements


ENDPOINT = "/internal/v1/raft/committed-placement-v1"
MAX_REPLY_BYTES = 64 * 1024
# Match the pinned input bound of verify_raft_placement.py.
MAX_CAPTURE_BYTES = 2 * 1024 * 1024


def collect(stage, request, *, timeout=30.0, clock=time.monotonic):
    """Return the original decoded reports, in numeric group and voter order.

    request(node_id, method, path, body, *, timeout, max_bytes) must address
    the approved voter directly, enforce authentication and a successful
    response, and bound its read by the remaining seconds and byte budget.
    Both body and response are UTF-8 JSON bytes. The caller pins the returned
    list separately from the approved stage for replay.
    """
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
    if not isinstance(approved, dict) or approved.keys() != {"groups", "placement"}:
        raise ValueError("expected Raft groups and approved placement")
    placement = approved["placement"]
    _validate_placement(approved["groups"], placement)
    if placement["backend"] != "raft":
        raise ValueError("expected an approved Raft placement")

    rows = []
    budget = MAX_CAPTURE_BYTES - 2  # JSON array brackets
    generations = placement["generations"]
    for group in sorted(map(int, generations)):
        # Validated generation keys are the complete incoming/outgoing union.
        for node in sorted(map(int, generations[str(group)])):
            target = {"group_id": group, "node_id": node}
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
            if not isinstance(row, dict) or any(
                type(row.get(k)) is not int or row[k] != value
                for k, value in target.items()
            ):
                raise ValueError("Raft response differs from requested group or voter")
            # Compact wire JSON can expand when saved by the caller.
            budget -= max(len(raw), len(json.dumps(row)))
            if budget < 0:
                raise ValueError("oversized Raft placement capture")
            rows.append(row)
    raft_committed_placements(rows, approved)
    remaining()
    return rows
