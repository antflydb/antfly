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

"""Observe a real takeover without treating the accepting gateway as the worker."""

from dataclasses import dataclass
from pathlib import Path

import pytest
import requests

from helpers import wait_until
from process_lifecycle import metadata_quorum_leader_id, quepaxa_metadata_assignment

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from recovery.evidence import canonical_json_sha256 as digest
    from recovery.operation_replica import _key, _public_job


@dataclass(frozen=True)
class Worker:
    index: int  # Zero-based position in the enrolled metadata roster.
    epoch: int  # Raft leader term or QuePaxa work assignment generation.


def worker(cluster):
    assert cluster.backend == cluster.data_backend
    if cluster.backend == "quepaxa":
        assignment = quepaxa_metadata_assignment(
            cluster.metadata_log_paths, cluster.metadata_procs
        )
        return Worker(*assignment) if assignment is not None else None
    assert cluster.backend == "raft"
    statuses = cluster.metadata_statuses(request_timeout_s=1)
    node = metadata_quorum_leader_id(statuses, cluster_size=len(cluster.metadata_procs))
    if node is None:
        return None
    status = statuses[node - 1]
    assert status and int(status["metadata_raft_local_node_id"]) == node
    return Worker(node - 1, int(status["metadata_raft_term"]))


def _read(operation, owner, suffix):
    endpoint = operation.target.metadata_public_urls[owner.index]
    try:
        response = operation.session.get(
            endpoint + "/restore/jobs" + suffix,
            timeout=3,
            allow_redirects=False,
        )
    except (requests.ConnectionError, requests.Timeout):
        return None
    if response.status_code in (404, 503) or (
        response.headers.get("X-Antfly-Metadata-Not-Leader", "").lower() == "true"
    ):
        return None
    assert response.status_code == 200, response.status_code
    return response.json()


def _bound_job(operation, row):
    job = _public_job(row)
    spec = operation.plan["spec"]
    assert job["job_id"] == operation.job_id
    assert job["key_sha256"] == digest(_key(operation.plan))
    assert job["backup_sha256"] == digest(spec["backup_id"])
    assert job["table_sha256"] == digest(spec["table"])
    assert job["table_manifest_sha256"] == operation.verified["table_manifest_sha256"]
    assert job["created_at_ms"] > 0 and job["total_table_count"] == 1
    assert not job["cancel_requested"]
    return job


@dataclass(frozen=True)
class Attempt:
    owner: Worker
    number: int
    created_at_ms: int
    published: int


def observe_running(operation, previous=None):
    cluster = operation.target
    owner = worker(cluster)
    if owner is None or (
        previous
        and (owner.index == previous.owner.index or owner.epoch <= previous.owner.epoch)
    ):
        return None
    row = _read(operation, owner, "/" + operation.job_id)
    if row is None or worker(cluster) != owner:
        return None
    job = _bound_job(operation, row)
    # Raft may already have published the table name. No worker can
    # complete the data durability barrier while all data voters are held.
    assert job["phase"] in ("queued", "running")
    assert job["completed_table_count"] == 0
    assert job["published_table_count"] in (0, 1)
    if previous:
        assert job["created_at_ms"] == previous.created_at_ms
        assert job["published_table_count"] >= previous.published
    if job["phase"] != "running" or job["attempt_id"] <= (
        previous.number if previous else 0
    ):
        return None
    return Attempt(
        owner, job["attempt_id"], job["created_at_ms"], job["published_table_count"]
    )


def _observe_publication_turn(operation):
    # Each turn starts a separate CLI with a new observer challenge. A
    # read-only status check alone would not revalidate catalog authority.
    prior = operation.previous
    refreshed = operation._advance(lambda row: row["phase"] == "publish", 45)
    assert refreshed["revision"] > prior["revision"]
    assert refreshed["progress"]["job_id"] == operation.job_id
    assert refreshed["progress_sha256"] != prior["progress_sha256"]
    assert refreshed["evidence"]["verify"] == operation.verified
    assert refreshed["publication_started"] and not refreshed["finished"]
    return refreshed


def take_over(operation):
    from voter_qualification import _hold_data_voters

    cluster = operation.target
    assert cluster.backend == cluster.data_backend == operation.plan["backend"]
    operation.prepare()
    staged = operation._staged_files()
    with _hold_data_voters(cluster):
        operation.submit()
        assert wait_until(
            lambda: observe_running(operation), timeout_s=45, interval_s=0.2
        )
        admitted = _observe_publication_turn(operation)
        before = wait_until(
            lambda: observe_running(operation), timeout_s=30, interval_s=0.2
        )
        assert before, "missing durable worker attempt"
        # Kill exactly the process whose running job we observed. The
        # successor must take over while the former worker remains dead.
        failed = cluster.metadata_procs[before.owner.index]
        assert failed.poll() is None
        failed.kill()
        assert failed.wait(timeout=10) < 0
        successor = wait_until(
            lambda: observe_running(operation, before),
            timeout_s=60,
            interval_s=0.25,
        )
        assert successor, ("no takeover", cluster.backend, before.owner, before.number)
        assert operation._turn("status") == admitted
        cluster.restart_crashed_node(metadata=True, index=before.owner.index)
        # Full-roster controller admission resumes only after the killed
        # voter has restarted. Never submit a second native request.
        _observe_publication_turn(operation)
        assert operation._staged_files() == staged
    publication = operation.complete_publication()
    assert publication["attempt_id"] >= successor.number
    return before, successor


def only_publication(operation, successor):
    # The target is private to this operation and has no prior restore
    # jobs. Do not filter by the expected idempotency key or phase, which
    # could conceal a duplicate or a still-running job.
    def inspect():
        owner = worker(operation.target)
        if owner is None:
            return None
        page = _read(operation, owner, "?limit=2")
        if page is None or worker(operation.target) != owner:
            return None
        assert not page.get("next_cursor") and len(page["jobs"]) == 1
        job = _bound_job(operation, page["jobs"][0])
        assert job["created_at_ms"] == successor.created_at_ms
        assert job["attempt_id"] >= successor.number
        assert job["phase"] == "succeeded"
        assert job["published_table_count"] == job["completed_table_count"] == 1
        assert job["durability_pending_table_count"] == 0
        assert digest(job) == operation.publication["job_sha256"]
        return job

    job = wait_until(inspect, timeout_s=30, interval_s=0.25)
    assert job, "no authoritative publication receipt"
    return job
