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

"""Offline checks for the Raft and QuePaxa takeover observations."""

import signal
from types import SimpleNamespace
from unittest.mock import Mock, call, create_autospec

import pytest

import replica_takeover as takeover


@pytest.mark.parametrize(
    "scenario", ["takeover", "refused", "no-dispatch", "failed-dispatch", "failed-turn"]
)
def test_takeover_pauses_once_at_admitted_dispatch_and_resumes_voters(
    monkeypatch, scenario
):
    voters = [Mock() for _ in range(3)]
    for process in voters:
        process.poll.return_value = None
    failed = Mock()
    failed.poll.return_value = None
    failed.wait.return_value = -signal.SIGKILL
    cluster = SimpleNamespace(
        backend="raft",
        data_backend="raft",
        data_procs=voters,
        metadata_procs=[failed, Mock(), Mock()],
        restart_crashed_node=Mock(),
    )
    before = takeover.Attempt(takeover.Worker(0, 7), 2, 1234, 1)
    successor = takeover.Attempt(takeover.Worker(1, 8), 3, 1234, 1)

    def signals(*expected):
        for process in voters:
            assert process.send_signal.call_args_list == [call(s) for s in expected]

    def submit(*, before_submit):
        signals()
        if scenario == "refused":
            raise RuntimeError("refused")
        if scenario != "no-dispatch":
            before_submit()
            before_submit()  # Multiple dispatch hooks still own a single pause.
            signals(signal.SIGSTOP)
            if scenario == "failed-dispatch":
                raise RuntimeError("failed-dispatch")
        return {"job_id": "41"}

    def observe(operation, previous=None):
        signals(signal.SIGSTOP)
        if scenario == "failed-turn":
            raise RuntimeError("failed-turn")
        return successor if previous else before

    def complete():
        signals(signal.SIGSTOP, signal.SIGCONT)
        return {"attempt_id": successor.number}

    op = Mock(target=cluster, plan=dict(backend="raft"))
    op.submit.side_effect = submit
    op._turn.return_value = "admitted"
    op.complete_publication.side_effect = complete
    monkeypatch.setattr(takeover, "wait_until", lambda probe, **_: probe())
    monkeypatch.setattr(takeover, "observe_running", observe)
    monkeypatch.setattr(takeover, "_observe_publication_turn", lambda _: "admitted")
    if scenario == "takeover":
        assert takeover.take_over(op) == (before, successor)
        cluster.restart_crashed_node.assert_called_once_with(metadata=True, index=0)
    elif scenario == "no-dispatch":
        with pytest.raises(AssertionError, match="qualified restore dispatch"):
            takeover.take_over(op)
    else:
        with pytest.raises(RuntimeError, match=scenario):
            takeover.take_over(op)
    op.submit.assert_called_once()
    if scenario != "takeover":
        failed.kill.assert_not_called()
        op.complete_publication.assert_not_called()
    if scenario in ("refused", "no-dispatch"):
        signals()
    else:
        signals(signal.SIGSTOP, signal.SIGCONT)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_takeover_uses_one_independent_controller(tmp_path, monkeypatch, backend):
    import test_replica_takeover as fixture

    controller = tmp_path / "controller"
    controller.mkdir()
    inputs = tmp_path / "data" / "inputs"
    inputs.mkdir(parents=True)
    archive = inputs / "source.afe"
    archive.write_bytes(b"offline fixture")
    target = SimpleNamespace(
        backend=backend,
        data_node_ids=[4, 5, 6],
        data_api_urls=["mock://data"],
        fully_replicated_topology=lambda *a, **kw: (1, {10, 11, 12}),
    )
    operation = create_autospec(fixture.ReplicaOperation)
    monkeypatch.setattr(fixture, "ReplicaOperation", operation)
    monkeypatch.setattr(fixture, "take_over", lambda _: (None, None))
    monkeypatch.setattr(fixture, "only_publication", lambda *_: {})
    monkeypatch.setattr(
        fixture.backup, "_assert_group_local_rows", lambda *a, **kw: None
    )
    monkeypatch.setattr(fixture, "assert_index_rows", lambda *a, **kw: None)

    # Stop before the live process shutdown. Both constructors above this
    # boundary must bind to the same independently mounted operation slot.
    class AtRelease(Exception):
        pass

    def observe(migration, cluster, topology):
        assert cluster is target and migration.controller is controller
        assert migration.cancelled_groups == {
            node: set() for node in target.data_node_ids
        }
        raise AtRelease

    monkeypatch.setattr(fixture.Migration, "wait_for_release", observe)
    with pytest.raises(AtRelease):
        fixture._recover(
            target,
            SimpleNamespace(post=None),
            fixture.Workload("document"),
            inputs,
            None,
            archive,
            inputs / "ring",
            None,
            controller=controller,
        )
    operation.assert_called_once()
    assert operation.call_args.kwargs["controller"] is controller


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_takeover_worker_tracks_committed_assignment(tmp_path, backend):
    cluster = SimpleNamespace(
        backend=backend,
        data_backend=backend,
        metadata_procs=[SimpleNamespace(poll=lambda: None) for _ in range(3)],
    )
    if backend == "raft":
        statuses = [
            dict(
                metadata_raft_local_node_id=node,
                metadata_raft_term=7,
                metadata_raft_leader_id=2,
                metadata_raft_role="leader" if node == 2 else "follower",
            )
            for node in (1, 2, 3)
        ]
        cluster.metadata_statuses = lambda **_: statuses
    else:
        paths = [tmp_path / str(index) for index in range(3)]
        cluster.metadata_log_paths = paths
        for index, path in enumerate(paths):
            path.write_text(
                f"QuePaxa metadata work assigned node={index + 1} generation={7 if index == 1 else 6}\n"
            )
    assert takeover.worker(cluster) == takeover.Worker(1, 7)
    if backend == "raft":
        statuses[1]["metadata_raft_role"] = "follower"
    else:
        paths[1].write_text("QuePaxa metadata work suspended generation=7\n")
    assert takeover.worker(cluster) is None


@pytest.fixture
def admission():
    spec = dict(backup_id="backup", table="fixture")
    plan = dict(backend="raft", spec=spec)
    op = SimpleNamespace(
        plan=plan,
        target=object(),
        job_id="41",
        verified={"table_manifest_sha256": "b" * 64},
    )
    job = dict(
        job_id=op.job_id,
        idempotency_key=takeover._key(plan),
        backup_id=spec["backup_id"],
        table_name=spec["table"],
        table_manifest_sha256=op.verified["table_manifest_sha256"],
        scope="table",
        phase="running",
        attempt_id=3,
        created_at_ms=1234,
        cancel_requested=False,
        total_table_count=1,
        published_table_count=1,
        completed_table_count=0,
        durability_pending_table_count=1,
    )
    return op, job


@pytest.mark.parametrize(
    "fault", [None, "same_worker", "same_epoch", "same_attempt", "stale_read", "queued"]
)
def test_takeover_requires_new_owner_epoch_and_running_attempt(
    monkeypatch, admission, fault
):
    op, job = admission
    previous = takeover.Attempt(takeover.Worker(0, 7), 2, 1234, 1)
    new = takeover.Worker(
        0 if fault == "same_worker" else 2, 7 if fault == "same_epoch" else 8
    )
    samples = iter([new, previous.owner if fault == "stale_read" else new])
    if fault == "same_attempt":
        job["attempt_id"] = previous.number
    if fault == "queued":
        job["phase"] = "queued"
    monkeypatch.setattr(takeover, "worker", lambda _: next(samples))
    monkeypatch.setattr(takeover, "_read", lambda *_: job)
    observed = takeover.observe_running(op, previous)
    assert observed == (None if fault else takeover.Attempt(new, 3, 1234, 1))


@pytest.mark.parametrize(
    "change",
    [
        {"job_id": "42"},
        {"created_at_ms": 1235},
        {"published_table_count": 0},
        {"completed_table_count": 1},
        {"table_manifest_sha256": "c" * 64},
        {"backup_id": "other"},
        {"idempotency_key": "new"},
        {"cancel_requested": True},
    ],
)
def test_takeover_rejects_changed_admission(monkeypatch, admission, change):
    op, job = admission
    previous = takeover.Attempt(takeover.Worker(0, 7), 2, 1234, 1)
    monkeypatch.setattr(takeover, "worker", lambda _: takeover.Worker(2, 8))
    monkeypatch.setattr(takeover, "_read", lambda *_: job | change)
    with pytest.raises(AssertionError):
        takeover.observe_running(op, previous)


@pytest.mark.parametrize(
    "fault", [None, "duplicate", "truncated", "changed", "pending"]
)
def test_takeover_requires_one_durable_publication(monkeypatch, admission, fault):
    op, job = admission
    successor = takeover.Attempt(takeover.Worker(2, 8), 3, 1234, 1)
    job.update(
        phase="succeeded", completed_table_count=1, durability_pending_table_count=0
    )
    expected = takeover._public_job(job)
    op.publication = {"job_sha256": takeover.digest(expected)}
    if fault == "changed":
        job["attempt_id"] += 1
    if fault == "pending":
        job["durability_pending_table_count"] = 1
    page = {"jobs": [job, job] if fault == "duplicate" else [job]}
    if fault == "truncated":
        page["next_cursor"] = "40"
    monkeypatch.setattr(takeover, "worker", lambda _: successor.owner)
    monkeypatch.setattr(takeover, "_read", lambda *_: page)
    if fault:
        with pytest.raises(AssertionError):
            takeover.only_publication(op, successor)
    else:
        assert takeover.only_publication(op, successor) == expected


@pytest.mark.parametrize(
    "change",
    [
        {"revision": 1},
        {"progress_sha256": "old"},
        {"progress": {"job_id": "42"}},
        {"evidence": {"verify": {}}},
        {"publication_started": False},
        {"finished": True},
    ],
)
def test_takeover_needs_fresh_controller_observation(admission, change):
    op, _ = admission
    op.previous = dict(revision=1, progress_sha256="old")
    refreshed = dict(
        phase="publish",
        revision=2,
        progress_sha256="fresh",
        progress={"job_id": op.job_id},
        evidence={"verify": op.verified},
        publication_started=True,
        finished=False,
    )

    def advance(expected, timeout):
        assert timeout > 0 and expected(refreshed)
        return refreshed

    op._advance = advance
    assert takeover._observe_publication_turn(op) == refreshed
    refreshed.update(change)
    with pytest.raises(AssertionError):
        takeover._observe_publication_turn(op)
