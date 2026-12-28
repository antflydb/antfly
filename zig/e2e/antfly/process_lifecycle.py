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

"""Metadata owner discovery and bounded shutdown of test server roles.

Signal the complete role before joining so one slow server cannot keep its
peers accepting work. The role shares one graceful deadline; kill and reap
remain separate, bounded operations. Callers retain listener leases until this
function returns and stop dependent roles in their established order.
"""

import re
import signal
import subprocess
import time
from collections.abc import Sequence
from pathlib import Path


_METADATA_WORK = re.compile(
    r"QuePaxa metadata work (?:assigned node=(?P<node>\d+) generation=(?P<assigned>\d+)"
    r"|suspended generation=(?P<suspended>\d+))"
)


def quepaxa_metadata_worker(
    log_paths: Sequence[Path], processes: Sequence[subprocess.Popen]
) -> int | None:
    """Identify the live worker from its last committed assignment."""
    assignment = quepaxa_metadata_assignment(log_paths, processes)
    return assignment[0] if assignment is not None else None


def quepaxa_metadata_assignment(
    log_paths: Sequence[Path], processes: Sequence[subprocess.Popen]
) -> tuple[int, int] | None:
    """Return the live worker's zero-based index and assignment generation."""
    newest = 0
    owner = None
    for index, path in enumerate(log_paths):
        for event in _METADATA_WORK.finditer(path.read_text()):
            generation = int(event["assigned"] or event["suspended"])
            if generation < newest:
                continue
            if event["assigned"] and int(event["node"]) == index + 1:
                owner = index if processes[index].poll() is None else None
            elif generation > newest or owner == index:
                owner = None
            newest = generation
    return (owner, newest) if owner is not None else None


def metadata_quorum_leader_id(
    statuses: list[dict | None], *, cluster_size: int
) -> int | None:
    """Return a self-confirmed leader backed by a same-term voter quorum.

    Followers can legitimately lag an election by a heartbeat, so requiring
    every reachable node to report one leader turns normal Raft convergence
    into a false outage. A quorum in one term is the safety boundary; requiring
    the candidate to report itself as leader avoids routing to a stale hint.
    """
    if cluster_size < 1:
        return None

    quorum = cluster_size // 2 + 1
    observations: dict[tuple[int, int], int] = {}
    by_node: dict[int, dict] = {}
    for status in statuses:
        if not status:
            continue
        try:
            node_id = int(status["metadata_raft_local_node_id"])
            term = int(status["metadata_raft_term"])
            leader_id = int(status["metadata_raft_leader_id"])
        except (KeyError, TypeError, ValueError):
            continue
        if not (1 <= node_id <= cluster_size and 1 <= leader_id <= cluster_size):
            continue
        if node_id in by_node:
            continue
        by_node[node_id] = status
        if status.get("metadata_raft_local_voter", True):
            key = (term, leader_id)
            observations[key] = observations.get(key, 0) + 1

    # A majority cannot support two different observations in one term. Sort
    # by term so a quorum-confirmed newer election wins over stale hints.
    for (term, leader_id), count in sorted(observations.items(), reverse=True):
        if count < quorum:
            continue
        leader_status = by_node.get(leader_id)
        if not leader_status:
            continue
        try:
            leader_term = int(leader_status["metadata_raft_term"])
            self_leader_id = int(leader_status["metadata_raft_leader_id"])
        except (KeyError, TypeError, ValueError):
            continue
        if (
            leader_term == term
            and self_leader_id == leader_id
            and leader_status.get("metadata_raft_role") == "leader"
        ):
            return leader_id
    return None


def stop_processes(processes: Sequence[subprocess.Popen], *, grace_s=10.0, kill_s=5.0):
    deadline = time.monotonic() + grace_s
    for process in processes:
        if process.poll() is None:
            try:
                process.send_signal(signal.SIGTERM)
            except ProcessLookupError:
                pass
    remaining = []
    for process in processes:
        try:
            process.wait(timeout=max(0.0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            remaining.append(process)
    for process in remaining:
        try:
            process.kill()
        except ProcessLookupError:
            pass
    kill_deadline = time.monotonic() + kill_s
    failures = []
    for process in remaining:
        try:
            process.wait(timeout=max(0.0, kill_deadline - time.monotonic()))
        except subprocess.TimeoutExpired as error:
            failures.append(error)
    if failures:
        raise ExceptionGroup("owned server processes did not exit after kill", failures)
