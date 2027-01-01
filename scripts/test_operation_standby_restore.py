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

"""Pre-seed native job admission, loss, cold reopening and HA authority."""

import json
import secrets
import time
import zlib
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_operation_replica as replicated
import test_operation_standby_rewrap as roles
from recovery import operation_control, operation_standby_restore as standby, operations
from recovery.evidence import RecoveryDeadlineExceeded, canonical_json_sha256 as digest
from test_operation_managed import advance_to

harness = replicated.harness


def _ring(path, key, material=None):
    path.write_text(
        json.dumps(
            {
                "keys": [dict(id=key, key=material or secrets.token_hex(32))],
                "active": key,
            }
        )
    )
    path.chmod(0o600)
    return path


@pytest.fixture
def case(tmp_path, monkeypatch, harness):
    work = tmp_path.resolve()
    monkeypatch.setattr(Path, "is_mount", lambda path: path == work)
    root = work / "cluster"
    root.mkdir()
    node = roles.Node(root, "primary", 101)
    node.command += ["--host", "127.0.0.1", "--port", "101"]
    node.sync_standby_name, node.metadata_keyring = "standby-a", None
    node.status.update(current_lsn=0, slots=[])
    pending = root / "mock-primary-launch"
    node.ha_root.rename(pending)
    node.table_id = node.shard_id = None
    node.start(100)
    node.proc.args = (
        node.command[: node.command.index("--hot-standby-seed-capture-root")]
        + node.command[-4:]
    )
    peer = SimpleNamespace(
        node_id="standby-a",
        role="standby",
        proc=None,
        slot_name="standby-a",
        upstream_url=node.url,
        node_root=root / "standby-a",
        **roles.IDENTITY,
    )
    cluster = SimpleNamespace(primary=node, standby=peer, root=root)
    replicas = node.node_root / "replicas"
    workflow = replicas / "api-restore-jobs"
    workflow.mkdir(parents=True)
    (workflow / "directory.key").write_text("ad" * 16 + "/workflow")
    header = b"AFROOTI1" + (1).to_bytes(4, "little") + b"4" * 16
    (replicas / "root_identity.checkpoint").write_bytes(
        header + zlib.crc32(header).to_bytes(4, "little")
    )
    rings = _ring(root / "metadata.keys", "old"), _ring(root / "jobs.keys", "workflow")
    archive_key = _ring(Path(harness.spec["archive_keyring"]), "historical-9")
    expected = dict(
        rows={"one": {"body": "SENSITIVE-ROW"}}, index="by_body", matched=["one"]
    )

    def native(args, timeout, *, memory_bytes, deadline):
        assert deadline == operation_control.current().deadline
        assert operation_control.current().disposable_readers
        assert memory_bytes in (4 << 20, 64 << 20)
        assert args[1:3] == ["storage", "verify-directory-key"]
        assert args[5] in rings and 0 < timeout <= 10
        report = roles.envelope(args[3])
        if getattr(native, "alter", False):
            report["sha256"] = "34" * 32
        report["key_dependency"]["member"] = args[4]
        return report

    monkeypatch.setattr(standby, "native_report", native)
    destination = standby.standby_restore_destination(
        cluster, work, rings, archive_key, expected
    )
    h = replicated.staged_case(work, monkeypatch, harness, "hot_standby", destination)
    h.plan["spec"]["antfly"] = node.binary
    h.node, h.peer, h.rings, h.envelopes = node, peer, rings, native
    h.visible, h.placement = False, dict(name="reports", table_id="2", shards={"8": {}})
    h.expected, h.probes = expected, []

    def get(url, timeout, allow_redirects, stream):
        assert not allow_redirects and stream and 0 < timeout <= 2
        prefix = node.url + "/db/v1/"
        assert url.startswith(prefix)
        path = url.removeprefix(prefix)
        code = 200
        if path == "tables/reports":
            code = 200 if h.visible else 404
            body = h.placement
        elif path == "restore/jobs?limit=2&scope=table":
            body = dict(jobs=[h.job] if h.job else [], next_cursor=h.cursor)
        elif path == "restore/jobs?limit=2&scope=table&cursor=9":
            body = dict(jobs=[])
        elif path == "restore/jobs?limit=2&scope=table&cursor=39":
            body = dict(jobs=[h.job] if h.job else [])
        else:
            assert h.job and path == "restore/jobs/" + h.job["job_id"]
            body = h.job
        return SimpleNamespace(
            status_code=code,
            close=lambda: None,
            headers={},
            iter_content=lambda chunk_size: [json.dumps(body).encode()],
        )

    def probe(primary, deadline):
        assert primary is node and deadline > time.monotonic()
        h.probes.append(node.proc.pid)
        if getattr(h, "during", None):
            h.during()
        return deepcopy(h.expected)

    h.args = cluster, SimpleNamespace(get=get), work, rings, probe, h.plan

    def observe(challenge):
        h.requests.append(challenge)
        row = standby._capture(*h.args, challenge)
        if getattr(h, "mutate", None):
            h.mutate(row)
        return [digest(challenge), row]

    def turn(action="advance"):
        return operations.run(
            h.plan,
            h.checkpoint,
            operator_secret=h.secret,
            action=action,
            adapter=standby.StandbyRestoreAdapter(h.plan, observe=h.observe),
        )

    def succeed():
        replicated._success(h)
        (replicas / "group-8/table-db").mkdir(parents=True)
        h.visible = True

    def start(pid=111):
        node.table_id, node.shard_id = 2, 8
        pending.rename(node.ha_root)
        node.start(pid)

    h.turn, h.observe, h.succeed, h.start = turn, observe, succeed, start
    return h


def _submitted(h):
    proof = advance_to(h.turn, "publish")["evidence"]["verify"]
    assert not h.jobs
    assert h.turn()["phase"] == "publish"
    assert h.job["table_manifest_sha256"] == proof["table_manifest_sha256"]
    return proof


def _published(h):
    proof = _submitted(h)
    h.succeed()
    after = h.turn()
    assert after["phase"] == "retire"
    publication = after["evidence"]["publish"]
    assert publication["table_manifest_sha256"] == proof["table_manifest_sha256"]
    assert publication["requires_cold_rejoin"]
    assert (publication["table_id"], publication["shard_id"]) == (2, 8)
    return publication


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_lost_reply_and_replacement_resume_one_job_then_require_cold_primary(
    case, operation
):
    h = case
    h.plan["operation"] = operation
    assert h.turn("plan")["plan"]["estimated"] == dict(bytes=7, shards=1, rows=1)
    proof = advance_to(h.turn, "publish")["evidence"]["verify"]
    h.lose = True
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert h.job["table_manifest_sha256"] == proof["table_manifest_sha256"]
    with pytest.raises(ValueError, match="authorized"):
        h.turn("cancel")
    h.node.proc.pid += 1
    h.job.update(attempt_id=1, phase="running")
    assert h.turn()["progress"]["job_id"] == h.job["job_id"]
    assert h.turn()["phase"] == "publish" and not h.probes
    h.succeed()
    receipt = h.turn()["evidence"]["publish"]
    assert receipt["job_id"] == h.job["job_id"] and receipt["attempt_id"] == 3
    with pytest.raises(operations.OperationFailed):
        h.turn()
    for key in ("archive", "archive_keyring"):
        Path(h.plan["spec"][key]).unlink()
    h.stage.unlink()
    h.manifest.unlink()
    h.start()
    done = h.turn()
    assert done["finished"] and done["phase"] == "complete"
    assert done == h.turn("status") == h.turn() and len(h.jobs) == 1
    cold = done["evidence"]["retire"]
    assert cold["cold_recovery"] and not cold["source_retired"]
    assert cold["primary_sha256"] == digest(roles.IDENTITY)
    assert cold["placement_sha256"] == receipt["placement_sha256"]
    assert cold["envelopes_sha256"] == receipt["envelopes_sha256"]
    assert cold["workload_sha256"] == digest(h.expected)
    assert h.probes == [101, 111]
    for private in (
        "SENSITIVE-NATIVE-ERROR",
        "SENSITIVE-ROW",
        h.jobs[0],
        str(h.stage),
        "127.0.0.1",
    ):
        assert (
            private not in json.dumps(done)
            and private.encode() not in h.checkpoint.read_bytes()
        )


@pytest.mark.parametrize(
    "boundary", ["validate", "publish", "failed_claim", "older_page"]
)
def test_preseed_exact_restore_job_requires_submission_intent(case, boundary):
    replicated.check_unclaimed_job(case, boundary)


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_preseed_paginated_lost_submission_keeps_dispatch_proof(case, operation):
    case.plan["operation"] = operation
    replicated.check_lost_reply_on_older_page(case)


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_preseed_restores_lost_submission_after_pagination(case, operation):
    case.plan["operation"] = operation
    replicated.check_lost_reply_after_pagination(case)


@pytest.mark.parametrize("operation", ["migrate", "restore"])
def test_preseed_rechecks_setup_authority_after_dispatch_sync(
    case, monkeypatch, operation
):
    replicated.check_expired_admission(case, monkeypatch, operation)


def test_primary_budget_checked_before_claim(case):
    replicated.check_staging_limits(case)


def test_pause_resume_and_cancel_preserve_staging(case):
    h = case
    advance_to(h.turn, "verify")
    assert h.turn("pause")["paused"]
    assert not h.turn("resume")["paused"]
    after = h.turn("cancel")
    assert (
        after["phase"] == "cancelled"
        and after["evidence"]["cancel"]["private_staging_retained"]
    )
    assert h.stage.exists() and h.manifest.exists() and not h.jobs


@pytest.mark.parametrize(
    "fault",
    [
        "pid",
        "port",
        "standby",
        "activation",
        "ha",
        "legacy",
        "launch",
        "source",
        "controller",
        "receipt",
        "table",
        "workflow",
        "metadata",
        "archive",
        "manifest",
        "shard",
        "extra-file",
    ],
)
def test_exclusive_setup_gate_before_any_publication(case, fault):
    h = case
    advance_to(h.turn, "publish")
    n, spec = h.node, h.plan["spec"]
    if fault == "pid":
        n.proc.pid += 1
    elif fault == "port":
        n.proc.args[-1] = "99"
    elif fault == "standby":
        h.peer.proc = n.proc
    elif fault == "activation":
        (n.node_root / "standby-generations").mkdir()
    elif fault == "ha":
        n.ha_root.mkdir()
    elif fault == "legacy":
        (n.node_root / "ha").symlink_to("absent")
    elif fault == "launch":
        n.proc.args.extend(["--hot-standby-log", "/other"])
    elif fault == "source":
        Path(spec["archive"]).write_bytes(b"changed")
    elif fault == "controller":
        h.mutate = lambda row: row.update(owner=2)
    elif fault == "receipt":
        h.envelopes.alter = True
    elif fault == "table":
        h.visible = True
    elif fault == "workflow":
        _ring(h.rings[1], "workflow")
    elif fault == "metadata":
        n.key.write_text("33" * 16 + "/old")
    elif fault == "archive":
        _ring(Path(spec["archive_keyring"]), "historical-9")
    elif fault == "manifest":
        h.manifest.write_text("{}")
    elif fault == "shard":
        h.stage.write_bytes(b"modified")
    elif fault == "extra-file":
        (h.stage.parent / "other.afb").touch()
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert not h.jobs


@pytest.mark.parametrize(
    "fault",
    [
        "same-pid",
        "unscoped",
        "held",
        "receipt",
        "promotion",
        "wrong-peer",
        "slot",
        "new-standby",
        "table",
        "group",
        "ack",
        "identity",
        "fence-during-probe",
        "lookup",
        "job",
        "manifest",
        "envelope",
        "archive-ring-as-workflow",
        "status",
        "missing-index",
    ],
)
def test_cold_gate_requires_original_primary_process_and_verified_placement(
    case, fault
):
    h = case
    _published(h)
    n = h.node
    h.start()
    if fault == "same-pid":
        n.proc.pid = 100
    elif fault == "unscoped":
        n.table_id = 0
    elif fault == "held":
        n.fence["held"] = True
    elif fault == "receipt":
        n.fence["receipt"] = {}
    elif fault == "promotion":
        n.status["identity"]["timeline_id"] += 1
    elif fault == "wrong-peer":
        h.peer.slot_name = "outsider"
    elif fault == "slot":
        n.status["slots"] = [n.slot]
    elif fault == "new-standby":
        h.peer.node_root.mkdir()
    elif fault == "table":
        h.placement["table_id"] = "19"
    elif fault == "group":
        h.placement["shards"] = {"3": {}}
    elif fault == "ack":
        n.proc.args[n.proc.args.index("--hot-standby-sync-required") + 1] = "0"
    elif fault == "identity":
        h.mutate = lambda row: row["catalog"]["primary"].update(epoch=17)
    elif fault == "fence-during-probe":
        h.during = lambda: n.fence.update(held=True)
    elif fault == "lookup":
        h.expected["rows"] = {}
    elif fault == "job":
        h.job["attempt_id"] += 1
    elif fault == "manifest":
        h.job["table_manifest_sha256"] = "01" * 32
    elif fault == "envelope":
        h.envelopes.alter = True
    elif fault == "archive-ring-as-workflow":
        archive = Path(h.plan["spec"]["archive_keyring"])
        _ring(h.rings[1], "workflow", json.loads(archive.read_text())["keys"][0]["key"])
    elif fault == "status":
        n.status["node_id"] = "other"
    elif fault == "missing-index":
        del h.expected["index"]
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert len(h.jobs) == 1
    assert h.turn("status")["phase"] == "retire"


@pytest.mark.parametrize("boundary", ["placement", "probe"])
def test_withdrawn_preseed_inspection_stops_before_more_reads(
    case, monkeypatch, boundary
):
    h = case
    _submitted(h)
    h.succeed()
    deadline = time.monotonic_ns() + 5_000_000_000
    challenge = dict(
        phase="publish", deadline=deadline, job_id=h.job["job_id"], cursor=None
    )
    stopped = False
    sampled = standby._placement

    def withdraw():
        nonlocal stopped
        stopped = True

    def placement(*args):
        result = sampled(*args)
        if boundary == "placement":
            withdraw()
        return result

    def commitment(value):
        if value == h.expected:
            assert not stopped, "withdrawn data cannot become recovery evidence"
        return digest(value)

    monkeypatch.setattr(standby, "_placement", placement)
    if boundary == "probe":
        h.during = withdraw
        monkeypatch.setattr(standby, "digest", commitment)
    with (
        pytest.raises(InterruptedError, match="withdrawn"),
        operation_control.admitted(
            deadline / 1e9,
            h.plan["limits"],
            disposable_readers=True,
            cancelled=lambda: stopped,
        ),
    ):
        standby._capture(*h.args, challenge)
        pytest.fail("accepted a withdrawn observation")
    assert h.probes == ([] if boundary == "placement" else [100])
    assert h.turn("status")["phase"] == "publish"
    assert len(h.jobs) == 1


def test_setup_preserves_parent_limits_through_workload_commitment(case, monkeypatch):
    clock = [time.monotonic()]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    deadline = clock[0] + 3
    archive = Path(case.plan["spec"]["archive_keyring"])
    workload = standby._workload

    def late(expected, max_rows):
        assert max_rows == 1
        assert operation_control.current().deadline == deadline
        commitment = workload(expected, max_rows)
        clock[0] = deadline
        return commitment

    monkeypatch.setattr(standby, "_workload", late)
    with (
        pytest.raises(RecoveryDeadlineExceeded),
        operation_control.admitted(deadline, dict(case.plan["limits"], max_rows=1)),
    ):
        standby.standby_restore_destination(
            case.args[0], case.args[2], case.rings, archive, case.expected
        )
        pytest.fail("setup returned a late commitment before the parent closed")


@pytest.mark.parametrize("other", ["workflow", "archive"])
def test_setup_keys_are_independent_even_with_distinct_ids(case, other):
    h = case
    key = json.loads(h.rings[0].read_text())["keys"][0]["key"]
    archive = Path(h.plan["spec"]["archive_keyring"])
    if other == "workflow":
        _ring(h.rings[1], "workflow", key)
    else:
        _ring(archive, "historical-9", key)
    with pytest.raises(ValueError):
        standby.standby_restore_destination(
            h.args[0], h.args[2], h.rings, archive, h.expected
        )


@pytest.mark.parametrize(
    "change",
    [
        dict(shards=3),
        dict(catalog=[1]),
        dict(setup_pid=True),
        dict(node="standby-a"),
        dict(owners=["https://example.invalid"]),
        dict(workload_sha256=""),
        dict(probe_count=3),
        dict(probe_count=True),
        dict(epoch=0),
    ],
)
def test_preseed_has_no_quorum_or_remote_target(case, change):
    plan = case.plan
    if "shards" in change:
        plan["spec"].update(change)
    else:
        plan["spec"]["destination"].update(change)
    with pytest.raises(ValueError):
        standby.StandbyRestoreAdapter(plan)
    plan["backend"] = "raft"
    with pytest.raises(ValueError):
        standby.StandbyRestoreAdapter(plan)


def test_signed_observation_transport_and_new_challenge_for_each_turn(case):
    h = case
    h.observe = None
    supplied = deepcopy(h.plan)
    observer = standby.serve_standby_restore_observer(*h.args[:-1], supplied)
    supplied["spec"]["table"] = "other"
    with observer:
        _published(h)
        h.start()
        assert h.turn()["phase"] == "complete"
    assert not h.requests and h.probes == [100, 111]


def test_verification_detects_key_change_during_probe(case):
    _submitted(case)
    case.succeed()
    case.during = lambda: _ring(case.rings[0], "old")
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn("status")["phase"] == "publish"


def test_new_pid_after_lost_reply_cannot_create_another_job(case):
    h = case
    advance_to(h.turn, "publish")
    h.lose = True
    with pytest.raises(operations.OperationFailed):
        h.turn()
    h.node.proc.pid += 1
    original, h.job = h.job, None
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert len(h.jobs) == 1
    h.job = original
    assert h.turn()["progress"]["job_id"] == h.job["job_id"]


def test_no_credit_for_restarted_job_on_another_manifest(case):
    _submitted(case)
    case.succeed()
    case.job["table_manifest_sha256"] = "f1" * 32
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn("status")["phase"] == "publish"


def test_private_staging_reply_is_reconciled_before_any_native_submission(
    case, monkeypatch
):
    h = case
    advance_to(h.turn, "execute")
    original = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("phase") == "verify":
            raise SystemExit(75)
        return original(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(SystemExit) as fault:
            h.turn()
    assert fault.value.code == 75 and h.turn("status")["claimed"]
    assert not h.jobs
    staged = {p.name: (p.stat().st_ino, roles.sha(p)) for p in h.stage.parent.iterdir()}
    assert len(staged) == 3
    assert h.turn()["phase"] == "verify"
    assert staged == {
        p.name: (p.stat().st_ino, roles.sha(p)) for p in h.stage.parent.iterdir()
    }
    verified = h.turn()["evidence"]["verify"]
    assert verified["table_manifest_sha256"] == staged[h.manifest.name][1]
    assert not h.jobs
    assert h.turn()["progress"]["job_id"] == h.job["job_id"]
    assert h.job["table_manifest_sha256"] == staged[h.manifest.name][1]


def test_cli_stops_before_the_first_ha_launch_despite_extra_turns(case):
    with standby.serve_standby_restore_observer(*case.args):
        replicated.assert_cli_cold_rejoin(case, case.succeed, case.start)
    assert not case.requests and case.probes == [100, 111]


def test_running_replacement_must_have_acquired_a_fresh_attempt(case):
    _submitted(case)
    case.job.update(attempt_id=1, phase="running")
    assert case.turn()["phase"] == "publish"
    case.node.proc.pid += 1
    with pytest.raises(operations.OperationFailed):
        case.turn()
    case.job["attempt_id"] += 1
    assert case.turn()["phase"] == "publish"
    case.succeed()
    assert case.turn()["phase"] == "retire" and len(case.jobs) == 1


def test_unclaimed_seed_staging_blocks_admission(case):
    advance_to(case.turn, "publish")
    (case.args[0].root / "standby-staging").mkdir()
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert not case.jobs


def test_fence_replacement_during_read_cannot_confirm_recovery(case):
    _published(case)
    case.start()

    def move():
        fence = case.node.ha_root / "fence.wal"
        fence.rename(case.node.node_root / "different-fence")
        fence.mkdir()

    case.during = move
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn("status")["phase"] == "retire"


@pytest.mark.parametrize(
    "value",
    [
        True,
        None,
        {},
        dict(index="by_body", rows={}, matched=[]),
        dict(index="by_body", rows={"one": {}}, matched=["wrong"]),
        dict(index="by_body", rows={"one": {}}, matched=[]),
        dict(index="by_body", rows={"one": {}, "two": {}}, matched=["one", "two"]),
    ],
)
def test_recovery_requires_actual_bounded_row_and_index_results(value):
    with pytest.raises(ValueError):
        standby._workload(value, 1)
