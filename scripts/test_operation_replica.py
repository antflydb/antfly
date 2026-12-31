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

"""Bounded native job orchestration with signed, restartable controller slots."""

import json
import os
import secrets
import time
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation
import test_operation_restore as restored
from recovery import native, operation_control, operation_replica as replica, operations
from recovery.evidence import canonical_json_sha256 as digest
from test_operation_managed import LostReply, advance_to
from test_operations import after_receipt_sync

harness = restored.harness


@pytest.fixture(params=["raft", "quepaxa"])
def case(tmp_path, monkeypatch, request, harness):
    return staged_case(tmp_path, monkeypatch, harness, request.param)


def _queued_job(plan, manifest_sha256):
    return dict(
        job_id="38",
        attempt_id=0,
        scope="table",
        table_name="reports",
        idempotency_key=replica._key(plan),
        phase="queued",
        backup_id="nightly",
        table_manifest_sha256=manifest_sha256,
        cancel_requested=False,
        created_at_ms=200,
        total_table_count=1,
        published_table_count=0,
        completed_table_count=0,
        durability_pending_table_count=0,
        error="SENSITIVE-NATIVE-ERROR",
    )


def staged_case(tmp_path, monkeypatch, harness, backend, destination=None):
    """Same archive, stage-only restore and exact native-job contract for all adapters."""
    monkeypatch.delenv("ANTFLY_TOKEN", raising=False)
    monkeypatch.setenv("ANTFLY_USERNAME", "operator")
    monkeypatch.setenv("ANTFLY_PASSWORD", secrets.token_hex(32))
    work = tmp_path.resolve()
    state, mailbox, repository = (
        work / name for name in ("state", "observer", "repository")
    )
    for path in (state, mailbox, repository):
        path.mkdir(mode=0o700)
    key = work / "observation"
    key.touch(mode=0o600)
    key.write_bytes(secrets.token_bytes(32))
    dest = destination or dict(
        backend=backend,
        catalog=[1, 2, 3],
        generation="ab" * 16 if backend == "quepaxa" else "",
        cluster="ef" * 16,
        roots_sha256="11" * 32,
        primary_sha256="22" * 32,
        voters=["4", "5", "6"],
        owners=[f"http://127.0.0.1:42{i}" for i in range(3)],
    )
    spec = dict(
        archive=harness.spec["archive"],
        archive_sha256=harness.spec["archive_sha256"],
        archive_size=7,
        archive_keyring=harness.spec["archive_keyring"],
        antfly=harness.spec["antfly"],
        observer_dir=str(mailbox),
        observer_secret=str(key),
        observer_sha256=restored._sha(key),
        table="reports",
        backup_id="nightly",
        connection="approved",
        shards=1,
        repository=str(repository),
        destination=dest,
    )
    plan = dict(
        version=1,
        backend=backend,
        operation="migrate" if backend == "raft" else "restore",
        operation_id=secrets.token_hex(16),
        spec=spec,
        limits=dict(
            max_rows=2, memory_bytes=64 << 20, max_bytes=1 << 20, concurrency=1
        ),
    )
    h = SimpleNamespace(
        plan=plan,
        secret=os.urandom(32),
        stage=repository / "nightly.afb",
        manifest=repository / "nightly-metadata.json",
        jobs=[],
        key=key,
        checkpoint=state / (plan["operation_id"] + ".json"),
        cursor=None,
        emitted=None,
        requests=[],
        job=None,
        lose=False,
        processes=dict(
            data={"4": 44, "5": 45, "6": 46}, catalog={"1": 31, "2": 32, "3": 33}
        ),
        placement="35" * 32,
        envelopes="ff" * 32,
        header=dict(harness.header, payload_format="other"),
        catalog=dict(index=6, term=3, leader=1)
        if backend == "raft"
        else dict(index=6, prefix="13" * 32),
    )
    h.inspection = dict(
        source=dict(
            format="portable",
            size_bytes=h.header["payload_bytes"],
            sha256="98" * 32,
            archive_protection=dict(
                ciphertext_sha256=spec["archive_sha256"],
                ciphertext_size_bytes=7,
                **{
                    k: deepcopy(h.header[k])
                    for k in (
                        "stream_id",
                        "key_dependency",
                        "cipher",
                        "envelope_cipher",
                        "wrapping_key_id",
                    )
                },
            ),
        ),
        compatibility={},
        completeness=dict(scan_complete=True),
        inventory=dict(shards=1),
    )

    def native(
        argv,
        timeout,
        *,
        scratch,
        memory_bytes,
        deadline,
        read_check,
        before_spawn,
        cooperative_deadline,
    ):
        assert memory_bytes == plan["limits"]["memory_bytes"]
        assert timeout > 0 and scratch == repository
        assert deadline == operation_control.current().deadline
        args = argv[4:]
        assert cooperative_deadline == ("--stage-only" in args)
        if args[0] == "restore":
            before_spawn()
        else:
            assert before_spawn is None
        if args[0] == "backup":
            read_check()
        else:
            assert read_check is None

        def option(flag):
            return args[args.index(flag) + 1]

        if args[:2] == ["backup", "verify"]:
            return h.header
        if args[:2] == ["backup", "inspect"]:
            return h.inspection
        assert args[0] == "restore"
        assert option("--table") == "reports" and option("--backup-id") == "nightly"
        assert option("--location") == repository.as_uri()
        if "--stage-only" in args:
            assert "--idempotency-key" not in args and "--url" not in args
            assert option("--source-sha256") == spec["archive_sha256"]
            if not h.stage.exists():
                h.stage.write_bytes(b"portable")
                h.manifest.with_suffix(".json.publish.lock").touch(mode=0o600)
                shard = dict(
                    snapshot_path=h.stage.name,
                    artifact_size_bytes=8,
                    artifact_sha256=restored._sha(h.stage),
                )
                h.manifest.write_text(
                    json.dumps(
                        dict(
                            table_name="reports",
                            backup_id="nightly",
                            format="portable",
                            shards=[shard],
                        )
                    )
                )
            return dict(
                table_name="reports",
                backup_id="nightly",
                table_manifest_sha256=restored._sha(h.manifest),
            )
        assert "--input" not in args and "--keyring" not in args
        assert option("--table-manifest-sha256") == restored._sha(h.manifest)
        assert option("--url") in dest["owners"]
        assert option("--idempotency-key") == replica._key(plan)
        assert h.job is None
        h.jobs.append(option("--idempotency-key"))
        h.job = _queued_job(plan, restored._sha(h.manifest))
        if h.lose:
            raise InterruptedError("SENSITIVE-NATIVE-ERROR")
        return h.job

    monkeypatch.setattr(replica, "native_report", native)

    def observe(challenge):
        h.requests.append(challenge)
        ready = None
        job = h.job
        if (
            job
            and challenge["cursor"]
            and int(job["job_id"]) >= int(challenge["cursor"])
        ):
            job = None
        if job and job["phase"] == "succeeded":
            ready = dict(
                processes=deepcopy(h.processes),
                table_id=33,
                groups=[2],
                placement_sha256=h.placement,
                reports_sha256="88" * 32,
                envelopes_sha256=h.envelopes,
            )
        sample = dict(
            destination_sha256=digest(dest),
            owner=h.catalog.get("leader", 1),
            catalog=deepcopy(h.catalog),
            cursor=h.cursor,
            job=replica._public_job(job) if job else None,
            ready=ready,
        )
        if h.emitted:
            return h.emitted
        return [digest(challenge), sample]

    h.observe = observe

    def turn(action="advance"):
        return operations.run(
            h.plan,
            h.checkpoint,
            operator_secret=h.secret,
            action=action,
            adapter=replica.ReplicaRestoreAdapter(h.plan, observe=h.observe),
        )

    h.turn = turn
    return h


def _success(case):
    case.job.update(
        phase="succeeded",
        attempt_id=3,
        published_table_count=1,
        completed_table_count=1,
        durability_pending_table_count=0,
    )


@pytest.mark.parametrize(
    "phase,next_phase",
    [("validate", "prepare"), ("prepare", "execute"), ("execute", "verify")],
)
def test_archive_reader_interruption_preserves_replica_turn(
    case, monkeypatch, phase, next_phase
):
    if phase != "validate":
        advance_to(case.turn, phase)
    stopped = False

    def reader(argv, timeout, *, read_check, **kwargs):
        nonlocal stopped
        assert argv[4] == "backup"
        stopped = True
        read_check()
        pytest.fail("archive reader ignored cancellation")

    def walk(*args, check_member, **kwargs):
        nonlocal stopped
        stopped = True
        check_member(case.stage, case.stage.stat())
        pytest.fail("staging walk ignored cancellation")

    with monkeypatch.context() as patch:
        if phase == "execute":
            patch.setattr(replica, "root_generation", walk)
        else:
            patch.setattr(replica, "native_report", reader)
        with (
            pytest.raises(operations.OperationFailed) as failure,
            operation_control.admitted(
                time.monotonic() + 120, case.plan["limits"], cancelled=lambda: stopped
            ),
        ):
            case.turn()
    assert failure.value.report["error"] == "interrupted"
    assert failure.value.report["phase"] == phase
    assert not case.jobs and case.stage.exists() == (phase == "execute")
    assert case.turn()["phase"] == next_phase


def test_single_job_lost_submission_poll_and_cold_rejoin(case):
    h = case
    assert h.turn("plan")["plan"]["estimated"] == {"bytes": 7, "shards": 1}
    verified = advance_to(h.turn, "publish")
    assert h.jobs == []
    assert verified["evidence"]["verify"]["table_manifest_sha256"] == restored._sha(
        h.manifest
    )
    h.lose = True
    with pytest.raises(operations.OperationFailed) as lost:
        h.turn()
    assert lost.value.report["error"] == "interrupted"
    with pytest.raises(ValueError, match="authorized"):
        h.turn("cancel")
    assert h.turn()["progress"]["job_id"] == "38"
    h.job.update(
        attempt_id=1,
        phase="running",
        published_table_count=1,
        durability_pending_table_count=1,
    )
    pending = h.turn()
    assert pending["phase"] == "publish" and "publish" not in pending["evidence"]
    assert h.requests[-1]["job_id"] == "38"
    _success(h)
    published = h.turn()
    assert published["phase"] == "retire" and len(h.jobs) == 1
    assert published["evidence"]["publish"]["requires_cold_rejoin"]
    assert published["wait_for"] == "cold_rejoin"
    with pytest.raises(operations.OperationFailed):
        h.turn()
    h.processes["data"] = {"4": 64, "5": 65, "6": 66}
    with pytest.raises(operations.OperationFailed):
        h.turn()
    h.processes["catalog"] = {"1": 51, "2": 52, "3": 53}
    Path(h.plan["spec"]["archive"]).unlink()
    Path(h.plan["spec"]["archive_keyring"]).unlink()
    h.stage.unlink()
    h.manifest.unlink()
    done = h.turn()
    assert done == h.turn("status") == h.turn()
    assert done["phase"] == "complete" and done["evidence"]["retire"]["cold_recovery"]
    for private in ("SENSITIVE-NATIVE-ERROR", h.jobs[0], str(h.stage), "127.0.0.1"):
        assert (
            private not in json.dumps(done)
            and private.encode() not in h.checkpoint.read_bytes()
        )


def _interrupt_cancellation(case, change):
    with pytest.MonkeyPatch.context() as patch:
        after_receipt_sync(patch, "cancelled", change)
        with pytest.raises(operations.OperationFailed) as failure:
            case.turn("cancel")
    pending = case.turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == "cancel" and pending["claimed"]
    assert pending["error"] == "rejected" and not pending["finished"]
    assert not pending["evidence"] and not case.jobs


def check_staging_limits(case):
    spec = case.plan["spec"]
    limits = case.plan["limits"]

    def reject():
        for action in ("plan", "advance", "cancel"):
            with pytest.raises(ValueError, match="replica operation exceeds limits"):
                case.turn(action)
            assert not case.checkpoint.exists() and not case.requests and not case.jobs

    # The isolated standby seed always has one shard and also reserves
    # rows for the enrolled recovery probes.
    if case.plan["backend"] != "hot_standby":
        spec["shards"] = limits["max_rows"] + 1
        reject()
    limits["max_rows"] = max(spec["shards"], spec["destination"].get("probe_count", 0))
    limits["max_bytes"] = spec["archive_size"] - 1
    reject()
    limits["max_bytes"] = spec["archive_size"]
    assert case.turn("plan")["phase"] == "plan"
    # Even before validation, the cancellation receipt must account for
    # concurrent staging without dispatching an observer or archive reader.
    partial = case.stage.parent / "partial"
    _interrupt_cancellation(case, partial.touch)
    cancelled = case.turn("cancel")
    assert cancelled["phase"] == "cancelled"
    assert cancelled["evidence"]["cancel"]["private_staging_retained"]
    assert partial.is_file()
    assert not case.requests and not case.jobs


def test_replica_budget_checked_before_claim(case):
    check_staging_limits(case)


@pytest.mark.parametrize("operation", ["migrate", "restore"])
@pytest.mark.parametrize("arrival", [True, False])
def test_cancel_rechecks_private_stage_through_receipt_sync(case, operation, arrival):
    case.plan["operation"] = operation
    advance_to(case.turn, "execute")
    before = len(case.requests)
    repository = case.stage.parent
    partial = repository / "partial"
    if arrival:
        _interrupt_cancellation(case, partial.touch)
    else:
        partial.touch()
        _interrupt_cancellation(case, partial.unlink)
    assert partial.exists() is arrival
    result = case.turn("cancel")
    assert result["phase"] == "cancelled"
    assert result["evidence"]["cancel"] == dict(
        unpublished=True, private_staging_retained=arrival, source_retired=False
    )
    assert result == case.turn("status") == case.turn("cancel")
    assert partial.exists() is arrival
    assert len(case.requests) == before and not case.jobs


def test_cancel_observes_only_repository_occupancy(case, monkeypatch):
    advance_to(case.turn, "execute")
    repository = case.stage.parent
    paths = [repository / f"partial-{i}" for i in range(8)]
    for path in paths:
        path.write_bytes(path.name.encode())
    original = os.scandir

    @contextmanager
    def bounded(path):
        with original(path) as entries:
            if Path(path) != repository:
                yield entries
                return

            def first():
                yield next(entries)
                pytest.fail("cancellation enumerated private staging")

            yield first()

    late = repository / "new-partial"
    with monkeypatch.context() as patch:
        patch.setattr(replica.os, "scandir", bounded)
        after_receipt_sync(patch, "cancelled", late.touch)
        result = case.turn("cancel")
    assert result["evidence"]["cancel"]["private_staging_retained"]
    assert late.is_file()
    assert all(path.read_bytes() == path.name.encode() for path in paths)
    assert not case.jobs


def _lose_stage(case, monkeypatch):
    advance_to(case.turn, "execute")
    original = operations.Cursor.save

    def lost(cursor, **fields):
        if fields.get("phase") == "verify":
            raise LostReply()
        return original(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lost)
        with pytest.raises(LostReply):
            case.turn()
    assert case.turn("status")["claimed"] and not case.jobs


def test_private_stage_is_resumable_and_cancellable(case, monkeypatch):
    _lose_stage(case, monkeypatch)
    inode = case.stage.stat().st_ino
    assert case.turn("pause")["paused"]
    assert not case.turn("resume")["paused"]
    assert case.turn()["phase"] == "verify"
    assert case.turn()["phase"] == "publish"
    Path(case.plan["spec"]["archive_keyring"]).unlink()
    cancelled = case.turn("cancel")
    assert cancelled["evidence"]["cancel"] == dict(
        unpublished=True, private_staging_retained=True, source_retired=False
    )
    assert case.stage.stat().st_ino == inode and not case.jobs


@pytest.mark.parametrize(
    "change", ["symlink", "hardlink", "missing", "mode", "payload", "unexpected"]
)
def test_retry_rejects_unsafe_repository_before_reopening_publisher(
    case, monkeypatch, change
):
    _lose_stage(case, monkeypatch)
    lock = case.manifest.with_suffix(".json.publish.lock")
    linked = case.stage.parent / "other"
    if change == "symlink":
        linked.symlink_to(case.stage.name)
    elif change == "hardlink":
        linked.hardlink_to(case.stage)
    elif change == "missing":
        lock.unlink()
    elif change == "mode":
        lock.chmod(0o644)
    elif change == "payload":
        lock.write_bytes(b"payload")
    elif change == "unexpected":
        linked.touch()

    monkeypatch.setattr(
        replica,
        "native_report",
        lambda *_args, **_kwargs: pytest.fail(
            "must not hand an untrusted repository to the native writer"
        ),
    )
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn("status")["phase"] == "execute"


@pytest.mark.parametrize("change", ["manifest", "lock"])
def test_retry_cannot_replace_a_committed_manifest_or_lock(case, monkeypatch, change):
    _lose_stage(case, monkeypatch)
    original = replica.native_report
    member = (
        case.manifest
        if change == "manifest"
        else case.manifest.with_suffix(".json.publish.lock")
    )

    def swapped(*args, **kwargs):
        receipt = original(*args, **kwargs)
        other = member.with_name("replacement")
        other.touch(mode=0o600)
        other.write_bytes(member.read_bytes())
        other.replace(member)
        return receipt

    monkeypatch.setattr(replica, "native_report", swapped)
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.jobs


@pytest.mark.parametrize(
    "change",
    [
        "archive",
        "wrong_kind",
        "keyring",
        "shard",
        "manifest",
        "extra",
        "source",
        "lock",
        "lock_mode",
        "lock_name",
    ],
)
def test_no_publication_on_invalid_inputs(case, change):
    if change == "archive":
        case.header["sha256"] = "ff" * 32
    elif change == "wrong_kind":
        advance_to(case.turn, "prepare")
        case.inspection["source"]["format"] = "native"
    else:
        advance_to(
            case.turn,
            "verify"
            if change == "manifest" or change.startswith("lock")
            else "publish",
        )
        if change == "extra":
            (case.stage.parent / "foreign.json").write_text("{}")
        elif change.startswith("lock"):
            lock = case.manifest.with_suffix(".json.publish.lock")
            if change == "lock":
                lock.write_bytes(b"unknown")
            elif change == "lock_mode":
                lock.chmod(0o666)
            else:
                lock.rename(case.stage.parent / "x.publish.lock")
        else:
            path = {
                "keyring": Path(case.plan["spec"]["archive_keyring"]),
                "manifest": case.manifest,
                "shard": case.stage,
                "source": Path(case.plan["spec"]["archive"]),
            }[change]
            path.write_bytes(b"changed")
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.jobs


@pytest.mark.parametrize(
    "fault",
    [
        "manifest",
        "table",
        "retry",
        "durability",
        "approval",
        "status",
        "id",
        "scope",
        "key",
        "rollback",
        "destination",
    ],
)
def test_never_credit_wrong_or_ambiguous_job(case, fault):
    advance_to(case.turn, "publish")
    assert case.turn()["progress"]["job_id"] == "38"
    case.job.update(attempt_id=1, phase="running")
    assert case.turn()["phase"] == "publish"
    _success(case)
    if fault == "rollback":
        case.catalog["index"] -= 1
    elif fault == "destination":
        prior = case.observe

        def swapped(challenge):
            response = prior(challenge)
            response[1]["destination_sha256"] = "ff" * 32
            return response

        case.observe = swapped
    else:
        case.job.update(
            {
                "manifest": dict(table_manifest_sha256="f1" * 32),
                "table": dict(table_name="elsewhere"),
                "retry": dict(attempt_id=0),
                "durability": dict(durability_pending_table_count=1),
                "approval": dict(cancel_requested=True),
                "status": dict(phase="failed"),
                "id": dict(job_id="39"),
                "scope": dict(scope="cluster"),
                "key": dict(idempotency_key="unrelated"),
            }[fault]
        )
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert len(case.jobs) == 1 and case.turn("status")["phase"] == "publish"


def check_unclaimed_job(case, boundary):
    observe = case.observe
    if boundary != "validate":
        advance_to(case.turn, "publish")
        if boundary == "failed_claim":
            case.observe = lambda challenge: [digest(challenge), None]
            with pytest.raises(
                operations.OperationFailed, match="observation_unavailable"
            ):
                case.turn()
        elif boundary == "older_page":
            case.cursor = "39"
            assert case.turn()["phase"] == "publish"
            case.cursor = None
    pin = restored._sha(case.manifest) if case.manifest.exists() else "11" * 32

    def premature(challenge):
        response = observe(challenge)
        response[1]["job"] = replica._public_job(_queued_job(case.plan, pin))
        return response

    case.observe = premature
    with pytest.raises(operations.OperationFailed) as rejected:
        case.turn()
    assert rejected.value.report["error"] == "rejected"
    assert str(rejected.value.__cause__) == (
        "premature native job or placement"
        if boundary == "validate"
        else "native job predates restore dispatch"
    )
    assert "job_id" not in rejected.value.report["progress"] and not case.jobs
    assert (
        operations._DISPATCH
        not in json.loads(case.checkpoint.read_bytes())["state"]["data"]
    )
    case.observe = observe
    if boundary == "validate":
        assert case.turn()["phase"] == "prepare"
    else:
        assert case.turn()["progress"]["job_id"] == "38"
        assert case.jobs == [replica._key(case.plan)]


@pytest.mark.parametrize(
    "boundary", ["validate", "publish", "failed_claim", "older_page"]
)
def test_exact_restore_job_requires_submission_intent(case, boundary):
    check_unclaimed_job(case, boundary)


def check_lost_reply_on_older_page(case):
    advance_to(case.turn, "publish")
    case.lose = True
    with pytest.raises(operations.OperationFailed, match="interrupted"):
        case.turn()
    # Newer jobs occupy the head page after the lost reply. Commit that
    # page and reopen the operation before reading the matching job.
    case.cursor = "39"
    original, case.job = case.job, None
    page = case.turn()
    assert page["phase"] == "publish" and "job_id" not in page["progress"]
    assert case.requests[-1]["cursor"] is None
    assert case.turn("pause")["paused"] and not case.turn("resume")["paused"]
    case.cursor, case.job = None, original
    observe = case.observe
    failed_pages = []

    def unavailable(challenge):
        failed_pages.append(challenge["cursor"])
        return [digest(challenge), None]

    case.observe = unavailable
    with pytest.raises(operations.OperationFailed, match="observation_unavailable"):
        case.turn()
    assert failed_pages == ["39"]
    case.observe = observe
    assert case.turn()["progress"]["job_id"] == "38"
    assert case.requests[-1]["cursor"] == "39"
    assert case.jobs == [replica._key(case.plan)]
    state = json.loads(case.checkpoint.read_bytes())["state"]
    assert "reconciling_dispatch" not in state["data"]


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_paginated_lost_submission_keeps_dispatch_proof(case, operation):
    case.plan["operation"] = operation
    check_lost_reply_on_older_page(case)


def check_lost_reply_after_pagination(case):
    advance_to(case.turn, "publish")
    case.cursor = "9"
    assert case.turn()["phase"] == "publish"
    assert not case.jobs and case.requests[-1]["cursor"] is None
    case.cursor = None
    case.lose = True
    with pytest.raises(operations.OperationFailed) as lost:
        case.turn()
    assert lost.value.report["error"] == "interrupted"
    assert case.requests[-1]["cursor"] == "9" and len(case.jobs) == 1
    # The committed job is newer than the final page. Reopen with new
    # authority, as can happen while the reply is unavailable.
    assert case.turn("pause")["paused"] and not case.turn("resume")["paused"]
    backend = case.plan["backend"]
    if backend == "hot_standby":
        case.succeed()
    else:
        if backend == "raft":
            case.catalog.update(term=4, leader=2, index=7)
        else:
            case.catalog.update(index=7, prefix="19" * 32)
        _success(case)
    listing = case.turn()
    assert case.requests[-1]["cursor"] is None
    assert case.requests[-1]["job_id"] is None
    assert listing["phase"] == "publish" and listing["progress"]["job_id"] == "38"
    assert case.turn()["phase"] == "retire"
    assert case.requests[-1]["job_id"] == "38" and len(case.jobs) == 1


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_paginated_restore_reconciles_after_catalog_change(case, operation):
    case.plan["operation"] = operation
    check_lost_reply_after_pagination(case)


def test_callback_cannot_submit_with_an_oversized_observation(case):
    advance_to(case.turn, "publish")
    observe = case.observe

    def oversized(challenge):
        response = observe(challenge)
        response[1]["padding"] = "x" * (256 << 10)
        return response

    case.observe = oversized
    with pytest.raises(operations.OperationFailed) as failure:
        case.turn()
    assert failure.value.report["error"] == "observation_unavailable"
    assert not case.jobs
    case.observe = observe
    assert case.turn()["progress"]["job_id"] == "38"


def check_expired_admission(case, monkeypatch, operation):
    case.plan["operation"] = operation
    advance_to(case.turn, "publish")
    with monkeypatch.context() as patch:

        def expire():
            cutoff = case.requests[-1]["deadline"]
            assert cutoff < operation_control.current().deadline * 1e9
            patch.setattr(time, "monotonic_ns", lambda: cutoff)

        after_receipt_sync(patch, "publish", expire, dispatch=True)
        with pytest.raises(operations.OperationFailed) as failure:
            case.turn()
    assert failure.value.report["error"] == "observation_unavailable"
    assert failure.value.report["phase"] == "publish" and not case.jobs
    assert (
        operations._DISPATCH
        not in json.loads(case.checkpoint.read_bytes())["state"]["data"]
    )
    expired = case.requests[-1]["nonce"]
    assert case.turn()["progress"]["job_id"] == "38"
    assert case.requests[-1]["nonce"] != expired
    assert case.jobs == [replica._key(case.plan)]


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_restore_rechecks_observer_after_dispatch_sync(case, monkeypatch, operation):
    check_expired_admission(case, monkeypatch, operation)


@pytest.mark.parametrize("seconds", [2, 0.0005])
def test_private_staging_charges_setup_to_native_deadline(case, monkeypatch, seconds):
    advance_to(case.turn, "execute")
    now = time.monotonic()
    started = []

    def probe(path):
        nonlocal now
        assert path == case.stage.parent
        now = operation_control.current().deadline - seconds
        return {}

    def spawn(command, **kwargs):
        assert "--stage-only" in command and "--input" in command
        assert command[-2:] == ["--deadline-ms", "1800"]
        started.append(command)
        raise InterruptedError("observed staging writer")

    with monkeypatch.context() as patch:
        patch.setattr(time, "monotonic", lambda: now)
        patch.setattr(replica, "native_report", native.native_report)
        patch.setattr(native, "scratch_environment", probe)
        patch.setattr(native.subprocess, "Popen", spawn)
        with pytest.raises(operations.OperationFailed) as failure:
            case.turn()
    assert failure.value.report["error"] == (
        "interrupted" if seconds == 2 else "deadline"
    )
    assert len(started) == (1 if seconds == 2 else 0)
    assert not case.jobs and not case.stage.exists()
    assert case.turn()["phase"] == "verify"


def test_restore_expired_during_native_scratch_probe_never_starts_writer(
    case, monkeypatch
):
    advance_to(case.turn, "publish")
    with monkeypatch.context() as patch:

        def probe(path):
            assert path == case.stage.parent
            cutoff = case.requests[-1]["deadline"]
            patch.setattr(time, "monotonic_ns", lambda: cutoff)
            return {}

        patch.setattr(replica, "native_report", native.native_report)
        patch.setattr(native, "scratch_environment", probe)
        patch.setattr(
            native.subprocess,
            "Popen",
            lambda *a, **kw: pytest.fail("expired observer started a writer"),
        )
        with pytest.raises(operations.OperationFailed) as failure:
            case.turn()
    assert failure.value.report["error"] == "observation_unavailable"
    assert not case.jobs
    assert (
        operations._DISPATCH
        not in json.loads(case.checkpoint.read_bytes())["state"]["data"]
    )
    assert case.turn()["progress"]["job_id"] == "38"


def test_restore_rechecks_job_retention_after_dispatch_sync(case, monkeypatch):
    advance_to(case.turn, "publish")
    now = replica.time.time_ns()

    def expire():
        monkeypatch.setattr(replica.time, "time_ns", lambda: now + 7 * 86400 * 10**9)

    after_receipt_sync(monkeypatch, "publish", expire, dispatch=True)
    with pytest.raises(operations.OperationFailed) as failure:
        case.turn()
    assert "unsafe native admission retry" in str(failure.value.__cause__)
    assert (
        operations._DISPATCH
        not in json.loads(case.checkpoint.read_bytes())["state"]["data"]
    )
    assert not case.jobs


def test_lost_reply_needs_exact_get_after_terminal_list_match(case):
    advance_to(case.turn, "publish")
    case.lose = True
    with pytest.raises(operations.OperationFailed):
        case.turn()
    _success(case)
    listing = case.turn()
    assert listing["phase"] == "publish" and "publish" not in listing["evidence"]
    assert listing["progress"]["job_id"] == "38" and case.requests[-1]["job_id"] is None
    assert case.turn()["phase"] == "retire"
    assert case.requests[-1]["job_id"] == "38" and len(case.jobs) == 1


def test_lost_reply_pins_submitter_principal_and_allows_password_rotation(
    case, monkeypatch
):
    advance_to(case.turn, "publish")
    case.lose = True
    with pytest.raises(operations.OperationFailed):
        case.turn()
    monkeypatch.setenv("ANTFLY_USERNAME", "different")
    with pytest.raises(operations.OperationFailed):
        case.turn()
    monkeypatch.setenv("ANTFLY_USERNAME", "operator")
    monkeypatch.setenv("ANTFLY_PASSWORD", secrets.token_hex(32))
    assert case.turn()["progress"]["job_id"] == "38"
    assert (
        len(case.jobs) == 1
        and os.environ["ANTFLY_PASSWORD"].encode() not in case.checkpoint.read_bytes()
    )


@pytest.mark.parametrize("mismatch", ["ciphertext", "payload", "key", "analysis"])
def test_only_credit_inspection_of_verified_ciphertext(case, mismatch):
    advance_to(case.turn, "prepare")
    source = case.inspection["source"]
    outer = source["archive_protection"]
    if mismatch == "ciphertext":
        outer["ciphertext_sha256"] = source["sha256"]
    elif mismatch == "payload":
        source["size_bytes"] = outer["ciphertext_size_bytes"]
    elif mismatch == "key":
        outer["wrapping_key_id"] = outer["key_dependency"]["key_reference"] = "other"
    else:
        case.inspection["compatibility"]["verdict"] = "blocked"
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.stage.exists()


def test_replay_and_repeated_or_backwards_page_do_not_authorize_admission(case):
    advance_to(case.turn, "publish")
    case.emitted = case.observe(case.requests[-1])
    with pytest.raises(operations.OperationFailed):
        case.turn()
    case.emitted = None
    case.cursor = "9"
    assert case.turn()["phase"] == "publish"
    assert not case.jobs
    for cursor in ("9", "12", "9&phase=failed"):
        case.cursor = cursor
        with pytest.raises(operations.OperationFailed):
            case.turn()
    assert not case.jobs
    case.cursor = None
    assert case.turn()["progress"]["job_id"] == "38"
    assert case.requests[-1]["cursor"] == "9"


def test_admission_cannot_be_replayed_past_job_retention(case, monkeypatch):
    advance_to(case.turn, "publish")
    now = replica.time.time_ns()
    monkeypatch.setattr(replica.time, "time_ns", lambda: now + 7 * 86400 * 10**9)
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.jobs


def test_cold_open_fences_placement_and_directory_substitution(case):
    advance_to(case.turn, "publish")
    case.turn()
    _success(case)
    published = case.turn()
    assert published["evidence"]["publish"]["envelopes_sha256"] == case.envelopes
    for pids in case.processes.values():
        for n in pids:
            pids[n] += 100
    for attr in ("placement", "envelopes"):
        old = getattr(case, attr)
        setattr(case, attr, "12" * 32)
        with pytest.raises(operations.OperationFailed):
            case.turn()
        setattr(case, attr, old)
    assert case.turn()["phase"] == "complete"


def test_reject_backend_change_and_authority_reuse(case):
    swapped = deepcopy(case.plan)
    swapped["backend"] = "raft" if swapped["backend"] == "quepaxa" else "quepaxa"
    with pytest.raises(ValueError, match="enrollment"):
        replica.ReplicaRestoreAdapter(swapped)
    case.secret = case.key.read_bytes()
    with pytest.raises(ValueError):
        case.turn()


@pytest.fixture
def observer(case, monkeypatch):
    import zlib

    from test_key_dependency import envelope
    from test_operation_voter import LocalCluster

    spec = case.plan["spec"]
    volume = case.checkpoint.parent.parent
    first = volume / "initial"
    first.mkdir()
    head = b"AFROOTI1" + (1).to_bytes(4, "little") + b"4" * 16
    (first / "root_identity.checkpoint").write_bytes(
        head + zlib.crc32(head).to_bytes(4, "little")
    )
    cluster = LocalCluster(
        case.plan["backend"], volume, SimpleNamespace(root=first, paths=[])
    )
    cluster.cli_binary = spec["antfly"]
    cluster.metadata_admin_urls = spec["destination"]["owners"]
    cluster.metadata_public_urls = [
        url + "/api/v1" for url in cluster.metadata_admin_urls
    ]
    keyring = volume / "primary"
    keyring.write_text(
        json.dumps(
            dict(
                active="migration",
                keys=[
                    dict(id=name, key=secrets.token_hex(32))
                    for name in ("migration", "historical")
                ],
            )
        )
    )
    keyring.chmod(0o600)
    cluster.process_env = {
        "TMPDIR": str(volume),
        f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING": str(keyring),
    }
    cluster.voter_primary_keyrings = {}
    snapshots = cluster.metadata_snapshots

    def inspect(**kwargs):
        return [dict(item, tables=[]) for item in snapshots(**kwargs)]

    cluster.metadata_snapshots = inspect
    cluster.fully_replicated_topology = lambda name, shard_count: (33, {51})
    spec["destination"] = replica.replica_destination(cluster)
    for node in cluster.data_node_ids:
        group = volume / f"data-{node}-replicas/group-51"
        (group / "table-db/change_journal").mkdir(parents=True)
        (group / "table-directory-key.enrolled").touch()
        for path in (group / "table-db", group / "table-db/change_journal"):
            (path / "directory.key").write_bytes(secrets.token_bytes(32))
    old = replica.native_report
    case.verified = []
    case.writer = "migration"

    def native(args, timeout, **kwargs):
        if args[1] != "storage":
            return old(args, timeout, **kwargs)
        assert kwargs["memory_bytes"] == case.plan["limits"]["memory_bytes"]
        assert kwargs["deadline"] == operation_control.current().deadline
        assert args[2] == "verify-directory-key" and args[-1] == keyring
        report_hash = restored._sha(args[3])
        case.verified.append(args[4])
        return dict(
            format="directory_key",
            store_id=report_hash[:32],
            index_format="graph",
            required_wal_cipher="aes256-gcm",
            sha256=report_hash,
            wrapping_key_id=case.writer,
            envelope_cipher="aes256-gcm",
            key_dependency=envelope(
                role="directory",
                scope="antfly/directory-primary-key/v1",
                member=args[4],
                key_reference=case.writer,
                recovery="cold_reopen_and_read",
            ),
        )

    monkeypatch.setattr(replica, "native_report", native)
    case.lookups = []

    def get(url, timeout, allow_redirects, stream):
        assert not allow_redirects and stream and 0 < timeout <= 2
        case.lookups.append(url)
        if url.startswith(cluster.metadata_admin_urls[0]):
            return SimpleNamespace(status_code=503, close=lambda: None)
        assert url.startswith(cluster.metadata_public_urls[1] + "/restore/jobs")
        if "?" in url:
            assert url.endswith("?limit=2&scope=table")
            payload = dict(jobs=[case.job] if case.job else [])
        else:
            assert case.job and url.endswith("/" + case.job["job_id"])
            payload = case.job

        def read(chunk_size):
            if getattr(case, "oversized", False):
                while True:
                    yield b"x" * chunk_size
            yield json.dumps(payload).encode()

        return SimpleNamespace(
            status_code=200, headers={}, iter_content=read, close=lambda: None
        )

    case.cluster = cluster
    case.primary = keyring
    case.observe = None
    case.observer_failures = []
    with replica.serve_replica_observer(
        cluster,
        SimpleNamespace(get=get),
        case.plan,
        quepaxa_samples=LocalCluster.catalog,
        observation_error=lambda exc: case.observer_failures.append(type(exc).__name__),
    ):
        yield case


def test_operator_reader_signed_mailbox_real_quorum_and_envelopes(observer):
    case = observer
    advance_to(case.turn, "publish")
    case.lose = True
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn()["progress"]["job_id"] == "38"
    _success(case)
    assert case.turn()["phase"] == "retire"
    assert len(set(case.verified)) == 6
    for proc in case.cluster.data_procs + case.cluster.metadata_procs:
        proc.pid += 100
    assert case.turn()["phase"] == "complete"
    assert case.verified[:6] == case.verified[6:]
    assert len(case.jobs) == 1 and len(case.lookups) == 8
    assert not list(Path(case.plan["spec"]["observer_dir"]).iterdir())


def test_cli_stops_at_cold_rejoin_even_when_more_turns_available(observer):
    def restart():
        for proc in observer.cluster.data_procs + observer.cluster.metadata_procs:
            proc.pid += 100

    assert_cli_cold_rejoin(observer, lambda: _success(observer), restart)


def assert_cli_cold_rejoin(case, succeed, restart):
    root = case.checkpoint.parent.parent
    plan = root / "operation.json"
    plan.write_text(json.dumps(case.plan))
    secret = root / "controller"
    secret.write_bytes(case.secret)
    secret.chmod(0o600)
    args = [
        "--plan",
        str(plan),
        "--state-dir",
        str(case.checkpoint.parent),
        "--controller-secret-file",
        str(secret),
    ]
    previous = encryption_operation.run(["plan", *args])
    for _ in range(8):
        previous = encryption_operation.run(
            ["advance", *args, "--if-match", previous["checkpoint_sha256"]]
        )
        if case.jobs:
            break
    assert previous["progress"]["job_id"] == "38"
    succeed()
    published = encryption_operation.run(["advance", *args, "--max-turns", "3"])
    assert (
        published["phase"] == "retire"
        and published["evidence"]["publish"]["requires_cold_rejoin"]
    )
    restart()
    complete = encryption_operation.run(
        ["advance", *args, "--if-match", published["checkpoint_sha256"]]
    )
    assert (
        complete["phase"] == "complete"
        and complete["evidence"]["retire"]["cold_recovery"]
    )


def test_operator_reader_requires_exact_mount_reporter_and_endpoint(observer):
    case = observer
    workspace = case.cluster.process_env["TMPDIR"]
    case.cluster.process_env["TMPDIR"] = str(case.checkpoint.parent)
    with pytest.raises(operations.OperationFailed) as denied:
        case.turn()
    assert case.observer_failures == ["ValueError"]
    assert denied.value.report["error"] == "observation_unavailable"
    serialized = json.dumps(denied.value.report)
    assert str(case.checkpoint.parent) not in serialized
    assert "outside approved volume" not in serialized
    assert not case.stage.exists()
    case.cluster.process_env["TMPDIR"] = workspace
    advance_to(case.turn, "publish")
    cluster = case.cluster
    case.oversized = True
    with pytest.raises(operations.OperationFailed):
        case.turn()
    case.oversized = False
    cluster.roots[5] += 1
    with pytest.raises(operations.OperationFailed):
        case.turn()
    cluster.roots[5] -= 1
    case.lookups.clear()
    enrolled = cluster.metadata_public_urls[0]
    cluster.metadata_public_urls[0] = "https://unknown.invalid/api/v1"
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.lookups
    cluster.metadata_public_urls[0] = enrolled
    case.primary.write_bytes(os.urandom(32))
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.lookups and not case.jobs


def test_operator_reader_missing_journal_blocks_cold_completion(observer):
    case = observer
    advance_to(case.turn, "publish")
    case.turn()
    _success(case)
    case.writer = "historical"
    with pytest.raises(operations.OperationFailed):
        case.turn()
    case.writer = "migration"
    assert case.turn()["phase"] == "retire"
    for proc in case.cluster.data_procs + case.cluster.metadata_procs:
        proc.pid += 100
    volume = case.cluster._data_volume(4)
    (volume / "data-4-replicas/group-51/table-db/change_journal/directory.key").unlink()
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn("status")["phase"] == "retire"
