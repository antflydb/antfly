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

"""Offline assertions for the migration fixtures' serving endpoints."""

import hashlib
import json
import struct
from contextlib import nullcontext
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from blake3 import blake3

import encryption_qualification as migration
from recovery_files import log_positions
from recovery import operation_control
from recovery.evidence import RecoveryDeadlineExceeded, canonical_json_sha256


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_protected_voter_fixture_binds_the_complete_backend_policy(backend):
    import test_backup_restore as backup

    options = backup._protected_voter(
        backend, auth_enabled=True, owner_volume=True
    ).values[0]
    assert options == {
        "backend": backend,
        "protect_primary": True,
        "protect_raft_transfer": backend == "raft",
        "protect_raft_wal": backend == "raft",
        "protect_quepaxa_replica": backend == "quepaxa",
        "auth_enabled": True,
        "owner_volume": True,
    }
    with pytest.raises(TypeError, match="enroll_store_roots"):
        backup._protected_voter(backend, enroll_store_roots=True)
    with pytest.raises(TypeError, match="protect_primary"):
        backup._protected_voter(backend, protect_primary=False)
    other = "quepaxa" if backend == "raft" else "raft"
    with pytest.raises(ValueError, match="retain its backend"):
        backup._protected_voter(backend, data_backend=other)


def test_protected_voter_fixture_cannot_substitute_for_standby():
    with pytest.raises(ValueError, match="voter backend"):
        migration.VoterAdapter("hot_standby").protected_options()


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_voter_restart_rejection_reports_only_changed_control_roles(
    tmp_path, monkeypatch, backend
):
    import voter_qualification as voter

    root = tmp_path.resolve()
    name = "group-112233/table-db"
    table = root / name
    journal = table / "change_journal"
    journal.mkdir(parents=True)
    content = b"private-key-control"
    receipt = {"sha256": hashlib.sha256(content).hexdigest()}
    stores = {name: receipt, name + "/change_journal": receipt}
    for member in stores:
        for file in ("directory.key", "wal.protection"):
            (root / member / file).write_bytes(content)
    plan = root / "stopped-plan"
    plan.write_text(json.dumps({"storage_modes": stores}))
    target = SimpleNamespace(backend=backend)
    controller = voter._RollingRewrap(target, 6, {}, None)
    controller.operation = dict(
        spec=dict(
            root=str(root),
            plan=str(plan),
            plan_sha256=hashlib.sha256(plan.read_bytes()).hexdigest(),
        ),
        limits={"max_bytes": 4096},
    )
    assert controller._changed_controls(stores) == {}
    (table / "directory.key").write_bytes(b"different-key-control")
    (journal / "wal.protection").unlink()
    (journal / "wal.protection").symlink_to(table / "wal.protection")
    changed = {"directory.key": {"table": 1}, "wal.protection": {"journal": 1}}
    assert controller._changed_controls(stores) == changed
    calls = []

    def reopen(action):
        calls.append(action)
        if action == "advance":
            controller.failure = [["ValueError", [["operation_voter.py", 1204]]]]
            return None
        assert action == "status"
        return {"error": "rejected"}

    controller.reopen = reopen
    monkeypatch.setattr(voter, "serve_voter_observer", lambda *a, **kw: nullcontext())
    monkeypatch.setattr(voter.backup, "wait_until", lambda poll, **kw: poll())
    with pytest.raises(AssertionError) as failure:
        controller.finish(stores)
    assert calls == ["advance", "status"]
    message = str(failure.value)
    assert "unverified voter restart" in message and "rejected" in message
    assert "operation_voter.py" in message and "journal" in message
    for private in (str(root), "112233", receipt["sha256"], "key-control"):
        assert private not in message
    plan.write_text("changed")
    assert controller._changed_controls(stores) == {"plan": "changed"}


def test_voter_observer_redacts_unavailable_capture(monkeypatch):
    import voter_qualification as voter

    def capture(*args, **kwargs):
        raise ValueError("private capture value")

    monkeypatch.setattr(voter, "capture_voters", capture)
    monkeypatch.setattr(voter.backup, "wait_until", lambda poll, **kw: poll())
    controller = voter._RollingRewrap(None, 6, {}, None)
    with pytest.raises(AssertionError) as failure:
        controller.observe()
    assert "ValueError" in str(failure.value)
    assert "private capture value" not in str(failure.value)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_post_rejoin_primary_inventory_keeps_identity_and_refreshes_controls(
    tmp_path, monkeypatch, backend
):
    import zlib
    from pathlib import Path

    import voter_qualification as voter

    # Use the production stopped-root collector and fixture files. Only the
    # native authentication and offline fleet subprocess are substituted.
    root = tmp_path / "data-7-replicas"
    root.mkdir()
    identity = b"AFROOTI1" + struct.pack("<I", 1) + bytes(range(16))
    (root / "root_identity.checkpoint").write_bytes(
        identity + struct.pack("<I", zlib.crc32(identity))
    )
    binary = tmp_path / "fixture"
    binary.touch()
    ring = tmp_path / "successor"
    ring.touch()
    target = SimpleNamespace(backend=backend, cli_binary=binary)
    group = root / "group-42"
    table = group / "table-db"
    session = root / "api-transaction-sessions"
    journal = table / "change_journal"
    enrolled = {}
    for index, path in enumerate((session, table, journal), 1):
        (path / "wal").mkdir(parents=True)
        (path / "wal.protection").write_bytes(bytes(64))
        (path / "wal/index").write_bytes(struct.pack("<16xQQ36x", 1, 0))
        envelope = path / "directory.key"
        envelope.write_bytes(bytes([index]))
        enrolled[str(path.relative_to(root))] = dict(
            store_id=f"{index:032x}", sha256=voter.file_sha256(envelope).hex()
        )
    (group / "table-directory-key.enrolled").touch()
    (journal / "manifest.bin").write_bytes(b"AFDMCK03" + bytes(80))
    # This key belongs to a separate consensus audit.
    consensus = group / "node-7/wal"
    consensus.mkdir(parents=True)
    (consensus / "directory.key").write_bytes(b"separate")
    current = voter._PrimaryCut(root, (42,), enrolled)
    mismatch = False

    def audit(cluster, copies, roots, successor, key_id, *, predecessor):
        assert cluster is target and set(roots) == {session, table}
        assert successor == ring and key_id == "migration" and predecessor
        items = []
        for item in copies:
            path = Path(item["path"])
            assert not path.is_relative_to(consensus)
            assert item["sha256"] == voter.file_sha256(path).hex()
            receipt = dict(ref=item["ref"])
            if item["format"] == "directory_key":
                name = str(path.parent.relative_to(root))
                receipt.update(
                    wrapping_key_id="successor",
                    expected_sha256=item["sha256"],
                    object_id="e" * 32 if mismatch else enrolled[name]["store_id"],
                )
            items.append(receipt)
        return "manifest", dict(
            copies=items, inventory_sha256=canonical_json_sha256(copies)
        )

    monkeypatch.setattr(voter.backup, "_audit_rotated_copies", audit)
    monkeypatch.setattr(voter, "qualify_directory_inventory", lambda *a, **kw: None)
    before = current.audit(target, ring)
    assert before["stores"] == 3 and before["verified_copies"] >= 6
    (table / "wal/index").write_bytes(struct.pack("<16xQQ36x", 2, 1))
    after = current.audit(target, ring)
    assert before["envelopes_sha256"] == after["envelopes_sha256"]
    assert before["inventory_sha256"] != after["inventory_sha256"]
    mismatch = True
    with pytest.raises(AssertionError):
        current.audit(target, ring)
    mismatch = False
    (group / "table-db.restore-stage-a-1").mkdir()
    with pytest.raises(voter.stopped.InvalidRotation, match="separate staged"):
        current.audit(target, ring)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "assignment",
        "plan",
        "voter",
        "revision",
        "projection",
        "published",
        "receipt",
    ],
)
def test_cancelled_restore_requires_the_original_plan_and_each_voter_receipt(
    tmp_path, monkeypatch, backend, fault
):
    import voter_qualification as voter

    target = SimpleNamespace(
        backend=backend,
        data_node_ids=[4, 5, 6],
        metadata_admin_urls=["first", "owner"],
        wait_for_metadata_work_owner=lambda: 1,
    )
    case = voter.Migration(
        migration.Workload("document"),
        migration.Evidence(backend, "document"),
        controller=tmp_path,
    )
    case.source_topology = (1, {11, 12, 13})
    groups = {31, 32, 33}
    plan = dict(id=list(struct.pack("<QQ", 7, 1)), cohort_digest=[4] * 32)
    projection = hashlib.sha256(
        json.dumps(plan, separators=(",", ":")).encode()
    ).hexdigest()

    def assigned(cluster, owner, job_id, node):
        assert cluster is target and (owner, job_id) == (2, "7")
        return dict(
            catalog=(2, "a" * 32),
            staging=(7, 1),
            plan_digest="05" * 32 if node == 6 and fault == "plan" else "03" * 32,
            cohort_digest="04" * 32,
            projection_sha256=projection,
            targets={1: (2, groups, "a" * 64, None)},
            assignments={
                (3 if node == 6 and fault == "assignment" else 2, group)
                for group in groups
            },
        )

    calls = []

    def observe(url, **kwargs):
        assert url == "owner/internal/v1/catalog/restore-staging-authority"
        request = kwargs["json"]
        node, group = request["node_id"], request["receipt"]["owner_group"]
        assert request["plan_id"] == plan["id"] and request["include_plan"]
        calls.append((node, group))
        change = fault if (node, group) == (6, 33) else None
        current = dict(plan, altered=True) if change == "projection" else plan
        response = dict(
            node_id=5 if change == "voter" else node,
            plan_id=plan["id"],
            metadata_group_id=2,
            metadata_incarnation="a" * 32,
            progress=dict(
                state="canceled",
                revision=8 if change == "revision" else 7,
                published_owners=int(change == "published"),
            ),
            job_json=json.dumps(dict(plan=current, plan_digest=[3] * 32)),
            receipt=[34 if change == "receipt" else group] * 32,
        )
        return SimpleNamespace(status_code=200, json=lambda: response)

    monkeypatch.setattr(voter.backup, "_wait_for_private_restore_plan", assigned)
    monkeypatch.setattr(voter.backup, "internal_service_headers", dict)
    monkeypatch.setattr(voter.backup, "wait_until", lambda probe, **_: probe())
    with pytest.raises(AssertionError) if fault else nullcontext():
        case._pin_cancelled_groups(target, dict(job_id="7", attempt_id=2))
        case._cancelled_receipts(target, SimpleNamespace(post=observe))
    if fault in ("assignment", "plan"):
        assert not calls
        return
    assert calls == [
        (node, group) for node in target.data_node_ids for group in sorted(groups)
    ]
    if fault:
        assert not hasattr(case, "raft_cancellation") and not case.evidence.observations
    elif backend == "raft":
        # A private apply projection cannot become a voting primary.
        assert not case.cancelled_groups
        assert case.raft_cancellation == dict(
            plan_blake3="03" * 32, job_id="7", revision=7, groups=sorted(groups)
        )
    else:
        assert case.cancelled_groups == dict.fromkeys(target.data_node_ids, groups)
        assert case.evidence.observations["cancelled_owners"]["assignments"] == 9


@pytest.mark.parametrize(
    "fault",
    (
        None,
        "reused-group",
        "hidden-archive",
        "pending-cleanup",
        "pending-intent",
        "quarantine",
        "substituted-disk",
        "changed-session",
        "changed-data",
        "changed-wal",
        "extra-archive",
        "changed-cancelled",
        "unknown-projection",
        "unverified-projection",
        "foreign-owner",
    ),
)
def test_raft_departure_reconciles_retained_image_and_drained_disk(
    tmp_path, monkeypatch, fault
):
    import shutil
    import zlib

    import voter_qualification as voter

    root = tmp_path / "data-6-replicas"
    root.mkdir()
    identity = b"AFROOTI1" + struct.pack("<I", 1) + bytes(range(16))
    identity += struct.pack("<I", zlib.crc32(identity))
    (root / "root_identity.checkpoint").write_bytes(identity)
    binary = tmp_path / "cli"
    binary.touch()
    ring = tmp_path / "successor"
    ring.touch()
    target = SimpleNamespace(backend="raft", cli_binary=binary)
    session = root / "api-transaction-sessions"
    group = root / "group-42"
    table = group / "table-db"
    journal = table / "change_journal"
    data = root / "data-apply-groups/group-42"
    wal = group / "node-6/raft-log/state-wal"
    files = {}
    stores = {}
    for index, path in enumerate(
        (session, table, journal, root / "data-apply-store", data, wal), 1
    ):
        path.mkdir(parents=True)
        envelope = path / "directory.key"
        envelope.write_bytes(bytes([index]))
        files[envelope] = voter.file_sha256(envelope)
        if path in (session, table, journal):
            stores[str(path.relative_to(root))] = dict(
                store_id=f"{index:032x}", sha256=files[envelope].hex()
            )
    (group / "table-directory-key.enrolled").touch()
    (session / "wal").mkdir()
    (session / "wal.protection").write_bytes(bytes(64))
    (session / "wal/index").write_bytes(struct.pack("<16xQQ36x", 1, 0))
    cut = voter._PrimaryCut(root, (42,), stores)
    destination = tmp_path / "departing-voter"
    cancelled = data.parent / "group-37"
    cancelled.mkdir()
    old = cancelled / "directory.key"
    old.write_bytes(b"cancelled")
    files[old] = voter.file_sha256(old)
    target.process_env = {"ANTFLY_RAFT_DATA_KEYRING": "apply-ring"}
    authority = dict(
        node=6,
        plan_blake3="1" * 64,
        job_id="101",
        revision=4,
        groups=[36, 37],
    )

    def verify(cli, path, owner, keyring, identifier):
        assert cli == binary and path == cancelled
        assert owner == f"antfly/data-raft/apply/v1/{identity[12:28].hex()}/group-37"
        assert keyring == "apply-ring" and identifier == "test"
        return dict(sha256="4" * 64 if fault == "foreign-owner" else files[old].hex())

    monkeypatch.setattr(voter.backup, "_verify_directory_key", verify)
    if fault == "unverified-projection":
        del files[old]
    if fault in ("foreign-owner", "unverified-projection"):
        with pytest.raises(AssertionError):
            voter._RaftDeparture.retain(target, 6, cut, destination, files, authority)
        assert not destination.exists()
        return
    departure = voter._RaftDeparture.retain(
        target, 6, cut, destination, files, authority
    )
    assert departure.archive.digest == cut.digest
    assert departure.binding["cancelled_apply"] == dict(authority, retained=[37])
    assert not voter._retirement_settled(root)
    trash = root / ".antfly-drop-trash"
    trash.mkdir()
    moved = group.rename(trash / "retired-replica-group-42-1")
    assert not voter._retirement_settled(root)
    if fault != "pending-cleanup":
        shutil.rmtree(moved)
        assert voter._retirement_settled(root)
    if fault in ("pending-intent", "quarantine"):
        name = (
            ".antfly-replica-retirement"
            if fault == "pending-intent"
            else ".antfly-recovery-quarantine"
        )
        (root / name).mkdir()
        (root / name / "batch").touch()
    elif fault == "reused-group":
        shutil.copytree(destination / group.name, group)
    elif fault == "hidden-archive":
        shutil.copytree(destination / group.name, root / "stash/copy")
    elif fault == "substituted-disk":
        (root / "root_identity.checkpoint").write_bytes(identity[:-1] + b"x")
    elif fault == "changed-session":
        (session / "directory.key").write_bytes(b"other")
    elif fault == "changed-data":
        (data / "directory.key").write_bytes(b"other")
    elif fault == "changed-wal":
        (destination / wal.relative_to(root) / "directory.key").write_bytes(b"other")
    elif fault == "extra-archive":
        shutil.copytree(session, destination / "extra")
    elif fault == "changed-cancelled":
        old.write_bytes(b"changed")
    elif fault == "unknown-projection":
        shutil.copytree(cancelled, data.parent / "group-99")

    def audit(cluster, successor, copies):
        assert cluster is target and successor == ring
        result = []
        for item in copies:
            receipt = dict(ref=item["ref"])
            if item["format"] == "directory_key":
                assert item["path"] == str(session / "directory.key")
                receipt.update(
                    wrapping_key_id="successor",
                    expected_sha256=item["sha256"],
                    object_id=stores[session.name]["store_id"],
                )
            result.append(receipt)
        return copies, dict(
            copies=result, inventory_sha256=canonical_json_sha256(copies)
        )

    monkeypatch.setattr(voter, "_audit_successor", audit)
    if fault is not None:
        with pytest.raises((ValueError, AssertionError)) as rejected:
            departure.audit(target, ring)
        if fault == "unknown-projection":
            assert rejected.value.args == (
                "unexpected Raft departure copy",
                "drained",
                {"missing": {}, "extra": {"group_apply": 1}, "unenrolled": {}},
            )
        return
    result = departure.audit(target, ring)
    assert departure.binding.items() <= result.items()
    assert result["removed_groups"] == [42] and result["session_copies"] >= 2
    assert result["session_sha256"] == stores[session.name]["sha256"]
    (session / "wal/index").write_bytes(struct.pack("<16xQQ36x", 2, 1))
    reread = departure.audit(target, ring)
    assert reread["session_inventory_sha256"] != result["session_inventory_sha256"]


@pytest.mark.parametrize("mode", ["observe", "submit", "abort", "expired", "retry"])
def test_restore_voters_pause_only_at_native_dispatch(tmp_path, mode):
    import os
    import sys

    from replica_operation import SCRIPTS, _WORKER, _run_controller

    # Use the real fixture subprocess and socket with a tiny stand-in for
    # controller work. A failed pause must prevent native publication.
    worker = _WORKER.replace(
        "from recovery.operations import Cursor, OperationFailed",
        """
from recovery.operations import Cursor, OperationFailed
from recovery.operations import Context, ObservationUnavailable
import time
def observe(args):
    Path("observed").touch()
    if args[0] == "observe":
        return {}
    def fresh():
        if Path("expired").exists():
            raise ObservationUnavailable("expired restore admission")
    retry = args[0] == "retry"
    def persist(member, rows):
        assert not retry and member == "restore-job" and rows is None
        Path("intent").touch(exist_ok=False)
    ctx = Context(
        operation_id="restore-job", phase="publish", deadline=time.monotonic()+10,
        max_rows=1, memory_bytes=1024, max_bytes=1024, check_current=fresh,
        evidence={}, retry=retry, dispatch_member="restore-job" if retry else None,
        save_dispatch=persist,
    )
    ctx.before_dispatch()
    Path("published").touch()
    return {}
encryption_operation.run = observe
""",
    )
    worker = "import os; os.chdir(" + repr(str(tmp_path)) + ")\n" + worker
    command = [
        sys.executable,
        "-B",
        "-c",
        worker,
        SCRIPTS,
        mode,
    ]
    pauses = []
    if mode == "retry":
        (tmp_path / "intent").touch()

    def pause():
        assert (tmp_path / "observed").exists() and (tmp_path / "intent").exists()
        if mode == "expired":
            (tmp_path / "expired").touch()
        assert not (tmp_path / "published").exists()
        pauses.append(True)
        if mode == "abort":
            raise RuntimeError("failed pause")

    if mode == "abort":
        with pytest.raises(RuntimeError, match="failed pause"):
            _run_controller(command, os.environ.copy(), pause)
    else:
        result = _run_controller(command, os.environ.copy(), pause)
        if mode == "expired":
            assert result.returncode == 1 and b"ObservationUnavailable" in result.stdout
        else:
            assert result.returncode == 0, result.stderr
    assert pauses == ([] if mode == "observe" else [True])
    assert (tmp_path / "published").exists() == (mode in {"submit", "retry"})


@pytest.mark.parametrize(
    "partial",
    [
        {},
        {"error": "partial"},
        {"status": None},
        {"status": "200"},
        {"status": 200.0},
        {"status": 403},
        {"status": 503},
        {"status": 200, "error": "unavailable"},
        {"status": 200, "resolved_indexes": "prefix-index"},
        {"status": 200, "hits": {"hits": {}}},
        {"status": 200, "hits": {"hits": [{}]}},
    ],
)
def test_incomplete_index_response_cannot_prove_presence_or_absence(partial):
    page = {"resolved_indexes": ["index"], "hits": {"hits": []}}
    valid = dict(page, status=200)
    assert migration.document_index_ids({"responses": [valid]}, "index") == []
    for hits in ([], [{"_id": "new"}]):
        valid = dict(valid, hits={"hits": hits})
        incomplete = {"responses": [valid, page | partial]}
        assert migration.document_index_ids(incomplete, "index") is None
        if "resolved_indexes" not in partial:
            assert migration.document_index_ids(incomplete, None) is None


def test_index_probe_requires_a_successful_envelope_and_at_least_one_page():
    empty = {"status": 200, "resolved_indexes": ["index"], "hits": {"hits": []}}
    for payload in ({}, {"responses": []}, {"responses": [empty], "error": "partial"}):
        assert migration.document_index_ids(payload, "index") is None


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize(
    "fault", [None, "missing", "duplicate", "stale", "wrong", "no-content", "partial"]
)
def test_migration_index_probes_check_the_served_cut(monkeypatch, mode, fault):
    # No database is needed to check how a serving endpoint's exact lookup
    # is interpreted. A stale hit must not count as a successful rejoin.
    values = {"current": "a", "missed": "b"}
    requests = []
    relational = mode == "relational"
    monkeypatch.setattr(migration, "wait_until", lambda check, **_: check())

    def post(url, **options):
        payload = options["json"]
        assert 0 < options["timeout"] <= 5
        assert payload["limit"] == 2
        if relational:
            assert url == "receiver/table/rows/query"
            assert payload["index"] == "by_body" and payload["schema_version"] == 0
            assert payload["lower"] == payload["upper"]
            (body,) = payload["lower"]["values"]
        else:
            assert url == "receiver/table/query"
            assert payload["full_text_index"] == migration.VOTER_TEXT_INDEX
            body = payload["full_text_search"]["match"]["text"]
        requests.append(body)
        found = [values[body]] if body in values else []
        if body == "missed" and fault == "missing":
            found = []
        if body == "current" and fault == "duplicate":
            found *= 2
        if body == "old" and fault == "stale":
            found = ["a"]
        status = 200
        if body == "old":
            if fault == "no-content":
                status = 204
            if fault == "partial":
                status = 206
        response = SimpleNamespace(status_code=status, raise_for_status=lambda: None)
        if relational:
            value = "wrong" if fault == "wrong" else body
            response.text = "\n".join(
                json.dumps({"_id": key, "row": {"body": value}}) for key in found
            )
        else:
            response.json = lambda: {
                "responses": [
                    {
                        "status": 200,
                        "resolved_indexes": []
                        if fault == "wrong" and body == "old"
                        else [migration.VOTER_TEXT_INDEX],
                        "hits": {"hits": [{"_id": key} for key in found]},
                    }
                ]
            }
        return response

    def check():
        return migration.assert_index_rows(
            post,
            "receiver/table",
            {key: {"body": body} for body, key in values.items()},
            schema_version=0 if relational else None,
            text_index=migration.VOTER_TEXT_INDEX,
            absent=("old",),
        )

    if fault:
        with pytest.raises(AssertionError, match="matched"):
            check()
    else:
        assert check() == ["a", "b"]
        assert requests == ["current", "missed", "old"]


@pytest.mark.parametrize("parent", [False, True])
def test_migration_index_probes_share_one_deadline(monkeypatch, parent):
    requested = []
    monkeypatch.setattr(migration.time, "monotonic", lambda: 1232 + len(requested))

    def post(url, **options):
        assert url == "receiver/table/rows/query"
        (body,) = options["json"]["lower"]["values"]
        requested.append((body, options["timeout"]))
        return SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            text=json.dumps({"_id": body, "row": {"body": body}}),
        )

    limits = dict(max_rows=2, max_bytes=2048, memory_bytes=4 << 20, concurrency=1)
    turn = operation_control.admitted(1234, limits) if parent else nullcontext()
    with pytest.raises(RecoveryDeadlineExceeded), turn:
        migration.assert_index_rows(
            post,
            "receiver/table",
            {key: {"body": key} for key in ("first", "second")},
            schema_version=1,
            text_index=None,
            deadline=1240 if parent else 1234,
        )
        pytest.fail("accepted late index result")
    assert requested == [("first", 2), ("second", 1)]


@pytest.mark.parametrize("boundary", ["point", "schema", "index", "retry"])
def test_preseed_probe_withdrawal_stops_before_next_request(monkeypatch, boundary):
    import standby_migration as seed

    calls = []
    rows = {k: {"body": k} for k in ("first", "second")}
    workload = migration.Workload("relational", rows=rows)
    node = SimpleNamespace(url="primary", _check=lambda reply: reply)
    monkeypatch.setattr(migration.time, "monotonic", lambda: 100 + len(calls))
    monkeypatch.setattr(
        migration.time, "sleep", lambda _: pytest.fail("retry after withdrawal")
    )

    def get(url, *, timeout):
        assert timeout == 2
        calls.append(url)
        if boundary == "point":
            return rows["first"]
        return {"schema": {"version": 1}}

    def post(url, *, timeout, **options):
        assert timeout == 1
        calls.append(url)
        if boundary == "retry":
            raise migration.requests.Timeout()
        return SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            text=json.dumps({"_id": "first", "row": rows["first"]}),
        )

    monkeypatch.setattr(seed, "requests", SimpleNamespace(get=get, post=post))
    stop = 1 if boundary in ("point", "schema") else 2
    limits = dict(max_rows=2, max_bytes=2048, memory_bytes=4 << 20, concurrency=1)
    with (
        pytest.raises(InterruptedError, match="withdrawn"),
        operation_control.admitted(102, limits, cancelled=lambda: len(calls) == stop),
    ):
        if boundary == "point":
            seed._assert_rows(node, workload, deadline=110)
        else:
            seed._assert_index(node, workload, deadline=110)
        pytest.fail("accepted withdrawn probe")
    assert len(calls) == stop


@pytest.mark.parametrize(
    "schema_version,fault",
    [
        (version, fault)
        for version in (None, 0)
        for fault in (None, "missing", "stale", "unresolved", "redirect")
    ]
    + [(0, "boolean_epoch"), (17, "wrong_epoch"), (17, None)],
)
def test_incoming_index_requires_all_local_groups(monkeypatch, schema_version, fault):
    import voter_qualification as voter

    endpoint = "http://incoming/db/v1"
    snapshot = {
        "tables": [{"table_id": 42, "name": "physical:reports"}],
        "ranges": [
            dict(table_id=42, group_id=group, start_key=start, end_key=end)
            for group, start, end in ((1, "", "4"), (2, "4", "c"), (3, "c", None))
        ],
    }
    rows = {key: {"body": "current" + key} for key in "08z"}
    calls = []
    monkeypatch.setattr(migration, "wait_until", lambda check, **_: check())
    monkeypatch.setattr(
        voter.backup, "internal_service_headers", lambda: {"service": "local"}
    )

    def post(url, **options):
        payload = options["json"]
        relational = schema_version is not None
        route = "rows/query" if relational else "query"
        local = url != f"{endpoint}/tables/reports/{route}"
        if relational:
            query = payload["_relational_query"] if local else payload
            (body,) = query["lower"]["values"]
            assert query == {
                "index": "by_body",
                "schema_version": schema_version,
                "fields": ["body"],
                "limit": 2,
                "lower": {"values": [body]},
                "upper": {"values": [body]},
            }
            if local:
                assert payload == {
                    "fields": ["body"],
                    "limit": 2,
                    "exclusive_to": True,
                    "_relational_query": query,
                }
        else:
            body = payload["full_text_search"]["match"]["text"]
        found = [key for key, row in rows.items() if body == row["body"]]
        indexes = [migration.VOTER_TEXT_INDEX]
        epoch, cursor = schema_version, "index-cursor"
        if local:
            assert options["allow_redirects"] is False
            assert options["headers"]["service"] == "local"
            assert options["headers"]["Authorization"] is None
            if not relational:
                assert options["headers"]["X-Antfly-Resolved-Indexes"] == "1"
            group = int(url.split("/groups/")[1].split("/")[0])
            suffix = "documents" if relational else "query"
            assert (
                url
                == f"http://incoming/internal/v1/groups/{group}/tables/physical%3Areports/{suffix}"
            )
            calls.append((group, body))
            if group == 2:
                if fault == "redirect":
                    return SimpleNamespace(status_code=307)
                if fault == "missing":
                    found = []
                if fault == "wrong_epoch":
                    epoch = 0
                if fault == "boolean_epoch":
                    epoch = False
                if fault == "unresolved":
                    cursor = None
                if body == "retired":
                    if fault == "stale":
                        found = ["8"]
                    if fault == "unresolved":
                        indexes = []
        if relational:
            return SimpleNamespace(
                status_code=200,
                raise_for_status=lambda: None,
                text="\n".join(
                    json.dumps(
                        dict(
                            _id=key,
                            row={"body": body},
                            schema_version=epoch,
                            cursor=cursor,
                        )
                    )
                    for key in found
                ),
            )
        page = {
            "status": 200,
            "resolved_indexes": indexes,
            "hits": {"hits": [{"_id": key} for key in found]},
        }
        return SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"responses": [page]},
        )

    def probe():
        return voter._probe_voter_indexes(
            SimpleNamespace(post=post),
            endpoint,
            snapshot,
            (42, {1, 2, 3}),
            "reports",
            rows,
            schema_version=schema_version,
            absent=("retired",),
        )

    if fault:
        with pytest.raises(
            AssertionError, match="redirected" if fault == "redirect" else "matched"
        ):
            probe()
    else:
        assert probe() == (sorted(rows), 3)
        assert calls == [
            (group, term)
            for group, key in enumerate("08z", 1)
            for term in ("current" + key, "retired")
        ]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "never_attempted",
        "never_interrupted",
        "plaintext",
        "leaked_body",
        "stale_activation",
        "wrong_group",
        "unconfirmed",
        "wrong_scope",
        "never_retried",
        "overwritten",
        "recreated",
        "stale_progress",
        "wrong_reply",
        "wrong_activation",
    ],
)
def test_interrupted_learner_requires_the_same_confirmed_cut(tmp_path, fault):
    from voter_qualification import _InterruptedLearner

    # Use the same public byte ramp for both outcomes. Only the scanner's
    # requested slice changes, so no sensitive input enters a fixture file.
    marker = bytes(range(23, 41)) if fault == "leaked_body" else bytes(range(90, 108))
    probe = _InterruptedLearner(tmp_path, 7, 42, [marker])
    route = "/internal/v1/groups/42/tables/catalog%3Aexample/quepaxa-successor"
    plan = b"a" * 32
    command = {
        "group": 42,
        "plan_digest": list(plan),
        "action": {"copy_learner": {"donor_node": 4, "index": 16}},
    }
    ready = {"group": 42, "plan_digest": list(plan), "cut": {"index": 17}}

    def send(body):
        assert probe.before_copy(route, json.dumps(body).encode()) is False

    send(command | {"action": {"stage": {}}})
    probe.after_copy(route, 200, b"{}")
    assert not tmp_path.joinpath("group-42").exists()
    try:
        if fault != "never_attempted":
            send(command)
            probe.after_copy(route, 503, b"TransitionDestinationProvisioningBusy")
            send(command)
            assert probe.destination.is_dir()
            assert probe.destination.name == f"node-7-learner-{plan.hex()}.snapshot"
            magic = b"AFQASNP2" if fault == "plaintext" else b"AFQASNP4"
            group = 43 if fault == "wrong_group" else 42
            body = (
                magic + struct.pack(">QQQ", group, 1, 16) + bytes(56) + bytes(range(64))
            )
            tag = b"t" * 32
            size = probe.partial.write_bytes(body + tag)
            scope = blake3(plan + struct.pack("<Q", 16)).digest()
            confirmed = size - 1 if fault == "unconfirmed" else size
            prefix = b"QPSPOOL1" + (bytes(32) if fault == "wrong_scope" else scope)
            prefix += tag + struct.pack("<QQ", size, confirmed)
            probe.progress.write_bytes(prefix + blake3(prefix).digest())
            status = 200 if fault == "never_interrupted" else 500
            probe.after_copy(route, status, b"{}")
            if fault == "leaked_body":
                assert isinstance(probe.failure, AssertionError)
                assert probe.failure.args == (
                    ("learner image contains a plaintext marker", 42, 16),
                )
            if probe.failure is None and fault != "never_retried":
                assert not probe.destination.exists()
                # A retry through a different donor can use the complete spool.
                command["action"]["copy_learner"]["donor_node"] = 5
                send(command)
                if fault == "overwritten":
                    probe.partial.write_bytes(body + b"x" * 32)
                if fault == "recreated":
                    probe.destination.write_bytes(probe.partial.read_bytes())
                    probe.partial.unlink()
                else:
                    probe.partial.rename(probe.destination)
                if fault != "stale_progress":
                    probe.progress.unlink()
                reply = 17 if fault == "wrong_reply" else 16
                probe.after_copy(route, 200, json.dumps({"index": reply}).encode())
        if fault == "wrong_activation":
            ready["plan_digest"][0] ^= 1
        if fault == "stale_activation":
            ready["cut"]["index"] = 15
        if fault is None:
            cut = probe.require_activation(ready)
            assert cut["interrupted_index"] == cut["installed_index"] == 16
            assert cut["republished_after_busy_index"] is None
            assert (
                cut["interrupted_sha256"]
                == cut["resumed_sha256"]
                == cut["installed_sha256"]
            )
            assert cut["confirmed_bytes"] == size
            assert cut["plan_blake3"] == plan.hex()
            assert (
                cut["progress_sha256"]
                == hashlib.sha256(prefix + blake3(prefix).digest()).hexdigest()
            )
        else:
            with pytest.raises(AssertionError):
                probe.require_activation(ready)
    finally:
        probe.unblock()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "busy",
        "denied",
        "wrong_plan",
        "recreated",
        "wrong_retry_ack",
        "stale_progress",
        "stale_image",
        "wrong_later_ack",
        "busy_retry",
        "busy_original",
        "busy_recreated",
        "busy_no_publication",
        "busy_wrong_reason",
        "busy_wrong_cut",
        "busy_wrong_ack",
        "stale_activation",
    ],
)
def test_learner_resumes_before_another_donor_advances(tmp_path, monkeypatch, fault):
    import voter_qualification as voter

    probe = voter._InterruptedLearner(tmp_path, 7, 42, [b"private marker"])
    probe.api_port = 4007
    route = "/internal/v1/groups/42/tables/catalog%3Aexample/quepaxa-successor"
    plan = b"a" * 32

    def command(node, index, digest=plan):
        return json.dumps(
            {
                "group": 42,
                "table": "catalog:example",
                "predecessor_epoch": 1,
                "plan_digest": list(digest),
                "action": {"copy_learner": {"donor_node": node, "index": index}},
            }
        ).encode()

    def image(index):
        return b"AFQASNP4" + struct.pack(">QQQ", 42, 1, index) + bytes(120) + b"t" * 32

    original = command(4, 16)
    assert not probe.before_copy(route, original)
    size = probe.partial.write_bytes(image(16))
    scope = blake3(plan + struct.pack("<Q", 16)).digest()
    prefix = b"QPSPOOL1" + scope + b"t" * 32 + struct.pack("<QQ", size, size)
    probe.progress.write_bytes(prefix + blake3(prefix).digest())
    probe.after_copy(route, 500, b"{}")
    assert probe.failure is None
    saved = probe.identity(probe.partial)
    calls = []

    def grant(body, purpose):
        assert body == original and purpose == "admin"
        return {"approval": "fixture"}

    def post(session, url, *, data, headers, allow_redirects, timeout):
        assert not session.trust_env and not allow_redirects
        assert url == f"http://127.0.0.1:4007{route}" and data == original
        assert headers["approval"] == "fixture" and headers["service"] == "fixture"
        assert 0 < int(headers["X-Antfly-Timeout-Ms"]) <= timeout * 1000 <= 5000
        assert probe.identity(probe.partial) == saved
        calls.append(data)
        if fault == "busy" and len(calls) == 1:
            return SimpleNamespace(
                status_code=503, content=b"TransitionDestinationProvisioningBusy"
            )
        if fault == "denied":
            return SimpleNamespace(status_code=403, content=b"refused")
        if fault == "recreated":
            probe.destination.write_bytes(probe.partial.read_bytes())
            probe.partial.unlink()
        else:
            probe.partial.rename(probe.destination)
        if fault != "stale_progress":
            probe.progress.unlink()
        ack = 18 if fault == "wrong_retry_ack" else 16
        return SimpleNamespace(
            status_code=200, content=json.dumps({"index": ack}).encode()
        )

    monkeypatch.setattr(voter.backup, "setting_authority_header", grant)
    monkeypatch.setattr(
        voter.backup, "internal_service_headers", lambda: {"service": "fixture"}
    )
    monkeypatch.setattr(voter.requests.Session, "post", post)
    later = command(5, 18, b"b" * 32 if fault == "wrong_plan" else plan)
    assert not probe.before_copy(route, later)
    assert calls == [original] * (
        0 if fault == "wrong_plan" else 2 if fault == "busy" else 1
    )
    if fault in (
        "denied",
        "wrong_plan",
        "recreated",
        "wrong_retry_ack",
        "stale_progress",
    ):
        assert isinstance(probe.failure, AssertionError)
    else:
        # The original inode and bytes must still be installed before the
        # recorder permits the later donor's actual command to run.
        assert probe.resumed and probe.identity(probe.destination) == saved
        assert not probe.partial.exists() and not probe.progress.exists()
        if fault and fault.startswith("busy_"):
            busy = (
                b"OtherFailure"
                if fault == "busy_wrong_reason"
                else b"TransitionDestinationProvisioningBusy"
            )
            probe.after_copy(route, 503, busy)
            retry = later if fault == "busy_retry" else command(6, 16)
            assert not probe.before_copy(route, retry)
        if fault and fault.startswith("busy_") and fault != "busy_retry":
            # The private retry consumed the interrupted partial. Another
            # donor at 16 must create its own spool before acknowledging.
            replacement = image(18 if fault == "busy_wrong_cut" else 16)
            if fault == "busy_recreated":
                replacement = replacement[:-32] + b"x" * 32
            if fault != "busy_no_publication":
                probe.partial.write_bytes(replacement)
                probe.partial.replace(probe.destination)
                assert probe.identity(probe.destination)[:2] != saved[:2]
            ack = 18 if fault == "busy_wrong_ack" else 16
        else:
            probe.partial.write_bytes(image(16 if fault == "stale_image" else 18))
            probe.partial.replace(probe.destination)
            ack = 16 if fault == "wrong_later_ack" else 18
        probe.after_copy(route, 200, json.dumps({"index": ack}).encode())
    activation = 17 if fault == "stale_activation" else 19
    ready = {"group": 42, "plan_digest": list(plan), "cut": {"index": activation}}
    if fault in ("busy_original", "busy_recreated"):
        cut = probe.require_activation(ready)
        assert cut["installed_index"] == cut["interrupted_index"] == 16
        assert cut["republished_after_busy_index"] == 18
        assert cut["resumed_sha256"] == cut["interrupted_sha256"] == saved[2].hex()
        assert cut["installed_sha256"] == hashlib.sha256(replacement).hexdigest()
        assert (cut["installed_sha256"] == cut["resumed_sha256"]) == (
            fault == "busy_original"
        )
    elif fault in (None, "busy", "busy_retry"):
        cut = probe.require_activation(ready)
        assert cut["interrupted_index"] == 16
        assert cut["installed_index"] == 18
        assert cut["republished_after_busy_index"] is None
        assert cut["activation_index"] == 19
        assert cut["resumed_sha256"] == cut["interrupted_sha256"] == saved[2].hex()
        assert cut["installed_sha256"] == hashlib.sha256(image(18)).hexdigest()
        assert cut["installed_sha256"] != cut["resumed_sha256"]
    else:
        with pytest.raises(AssertionError):
            probe.require_activation(ready)


@pytest.mark.parametrize(
    "message,category",
    [
        ("SQL preparation authority is not configured.", "preparation_authority"),
        ("A participating physical store root is not enrolled.", "store_root"),
        ("The SQL connection belongs to another API node.", "connection_owner"),
        ("SQL preparation authority is not configured. user-supplied content", None),
    ],
)
def test_voter_sql_diagnostic_only_discloses_recognized_categories(message, category):
    from retained_statement_qualification import _StatementFailure

    failure = _StatementFailure(
        "document",
        "capture",
        SimpleNamespace(
            status_code=409, json=lambda: {"code": "55000", "message": message}
        ),
    )
    detail = f" ({category})" if category else ""
    assert str(failure) == f"document capture HTTP 409 SQLSTATE 55000{detail}"


def test_voter_sql_boundary_reports_only_new_complete_error_markers(tmp_path):
    from retained_statement_qualification import _StatementFailure

    callback = b"runtime callback returned untransportable error method="
    boundary = b"runtime boundary unclassified error="
    sql = b"SQL execution internal failure err="
    log = tmp_path / "owner"
    log.write_bytes(b"error: " + callback + b"stale err=Previous\n")
    start = tuple(log_positions([log]))
    with log.open("ab") as stream:
        stream.write(b"warning: " + sql + b"RuntimeBoundaryFailure\n")
        stream.write(b"error: " + callback + b"open_read err=OwnerBusy\r\n")
        stream.write(
            b'{"ts":"2027-01-01T12:34:56Z","level":"err","scope":"default","msg":"'
            + callback
            + b'admit err=RetryLater"}\n'
        )
        stream.write(
            b"2027-01-01T12:34:56Z debug [default] " + boundary + b"CutExpired\n"
        )
        stream.write(
            b"2027-01-01T12:34:56Z err   [default] "
            + callback
            + b"open_read err=OwnerBusy\n"
        )
        stream.write(b"error: " + callback + b"scan err=Closed\n")
    failure = _StatementFailure(
        "relational",
        "capture",
        SimpleNamespace(
            status_code=500, json=lambda: {"code": "XX000", "message": "private"}
        ),
        start,
    )
    assert not failure.retry_capture
    assert str(failure) == (
        "relational capture HTTP 500 SQLSTATE XX000 (RuntimeBoundaryFailure,"
        "observed=boundary/CutExpired,observed=callback/admit/RetryLater,"
        "observed=callback/open_read/OwnerBusy)"
    )


def test_voter_sql_boundary_rejects_embedded_or_malformed_diagnostics(tmp_path):
    from retained_statement_qualification import _StatementFailure

    log = tmp_path / "owner"
    log.touch()
    start = tuple(log_positions([log]))
    callback = b"runtime callback returned untransportable error method="
    with log.open("ab") as stream:
        stream.write(b"query=SQL execution internal failure err=Private\n")
        stream.write(b"warning: SQL execution internal failure err=Private sql=data\n")
        stream.write(b"query=" + callback + b"user err=Secret\n")
        stream.write(b"error: " + callback + b"priv/ate err=Secret\n")
        stream.write(b"error: " + callback + b"a" * 81 + b" err=Secret\n")
        stream.write(b"error: " + callback + b"user err=Private key=data\n")
        stream.write(b"error: " + callback + b"user err=private\n")
        stream.write(b"debug: runtime boundary unclassified error=" + b"X" * 81 + b"\n")
        stream.write(
            b'{"ts":"2027-01-01T12:34:56Z","level":"err","scope":"default","msg":"'
            + callback
            + b'user err=Secret","sql":"more"}\n'
        )
        stream.write(b"error: " + callback + b"user err=Incomplete")
    failure = _StatementFailure(
        "document",
        "capture",
        SimpleNamespace(status_code=500, json=lambda: {"code": "XX000"}),
        start,
    )
    assert not failure.retry_capture
    assert str(failure) == "document capture HTTP 500 SQLSTATE XX000"


def test_voter_cancellation_reports_only_new_complete_stage_markers(tmp_path):
    from retained_statement_qualification import _StatementFailure

    log = tmp_path / "log"
    log.write_bytes(b"warning: managed_read_failure stage=owner class=Timeout\n")
    start = tuple(log_positions([log]))
    with log.open("ab") as stream:
        stream.write(b"warning: managed_read_failure stage=endpoint class=Timeout\n")
        stream.write(b"managed_read_failure stage=admission class=DeadlineExceeded\r\n")
        stream.write(b"managed_read_failure stage=private class=Timeout\n")
        stream.write(b"managed_read_failure stage=page class=Private\n")
        stream.write(b"query=managed_read_failure stage=page class=Canceled\n")
        stream.write(b"managed_read_failure stage=owner class=Timeout sql=private\n")
        stream.write(b"managed_read_failure stage=owner class=Timeout")
    response = SimpleNamespace(
        status_code=400,
        elapsed=timedelta(milliseconds=5123),
        json=lambda: {
            "code": "57014",
            "message": "The SQL operation was canceled or its deadline expired. private",
            "transaction_status": "private",
            "retryable": True,
        },
    )
    failure = _StatementFailure("document", "capture", response, start)
    assert not failure.retry_capture
    assert str(failure) == (
        "document capture HTTP 400 SQLSTATE 57014 (elapsed_ms=5123, "
        "observed=admission/DeadlineExceeded, observed=endpoint/Timeout)"
    )


@pytest.mark.parametrize(
    "message,category",
    [
        (
            "SQL session ownership changed; reconcile the original transaction"
            " before continuing. Reconnect through the active session owner;"
            " do not replay staged mutations.",
            "session_owner",
        ),
        (
            "The mutation outcome is unknown; it may already have committed.",
            "mutation_outcome",
        ),
        (
            "The peer may have executed the request; reconcile the transaction"
            " before retrying.",
            "peer_outcome",
        ),
        (
            "The mutation outcome is unknown; it may already have committed. private",
            None,
        ),
        (["private"], None),
    ],
)
def test_voter_uncertain_outcome_is_terminal_and_sanitized(message, category):
    from retained_statement_qualification import _StatementFailure

    response = SimpleNamespace(
        status_code=409,
        json=lambda: {"code": "40003", "message": message, "retryable": True},
    )
    failure = _StatementFailure("document", "capture", response)
    assert not failure.retry_capture
    detail = f" ({category})" if category else ""
    assert str(failure) == f"document capture HTTP 409 SQLSTATE 40003{detail}"


def test_released_statement_reports_only_bounded_implicit_stages(tmp_path):
    from datetime import timedelta

    from retained_statement_qualification import _StatementFailure

    response = SimpleNamespace(
        elapsed=timedelta(milliseconds=753),
        status_code=409,
        json=lambda: {
            "code": "40003",
            "message": "private",
            "transaction_status": "idle",
            "retryable": True,
        },
    )
    log = tmp_path / "log"
    marker = b"implicit SQL failure stage="
    log.write_bytes(marker + b"commit phase=active mutation=false err=Stale\n")
    start = tuple(log_positions([log]))
    with log.open("ab") as file:
        file.write(
            marker + b"commit phase=deciding mutation=false err=DeadlineExceeded\n"
        )
        file.write(
            marker + b"commit phase=deciding mutation=false err=Private sql=value\n"
        )
        file.write(marker + b"Other phase=deciding mutation=false err=Private\n")
        file.write(marker + b"commit phase=secret mutation=false err=Private\n")
        file.write(marker + b"commit phase=deciding mutation=false err=Incomplete")
    failure = _StatementFailure("document", "released", response, start)
    assert not failure.retry_capture
    assert str(failure) == (
        "document released HTTP 409 SQLSTATE 40003 (transaction=idle, elapsed_ms=753)"
        " (observed=implicit/commit/deciding/false/DeadlineExceeded)"
    )


def test_unconfirmed_scoped_admission_requires_a_known_stage_and_complete_error(
    tmp_path,
):
    from retained_statement_qualification import _StatementFailure

    response = SimpleNamespace(
        status_code=409,
        json=lambda: {"code": "40003", "retryable": True},
    )
    marker = b"scoped SQL admission failure stage="
    path = tmp_path / "log"
    path.write_bytes(marker + b"admit err=TooOld\n")
    start = tuple(log_positions([path]))
    with path.open("ab") as stream:
        stream.write(marker + b"session err=DeadlineExceeded\r\n")
        stream.write(marker + b"session err=DeadlineExceeded\n")
        stream.write(marker + b"session_scope err=LockOwnerBusy\n")
        stream.write(
            marker + b"session_reject_native err=MetadataMutationOutcomeUnknown\n"
        )
        stream.write(marker + b"session_reject_native err=Forbidden sql=private\n")
        stream.write(marker + b"arbitrary err=Private\n")
        stream.write(marker + b"admit err=Private sql=secret\n")
        stream.write(b"prefix=" + marker + b"admit err=Private\n")
        stream.write(b"SQL participant preparation failed phase=private\n")
        stream.write(b"SQL participant preparation failed phase=begin extra\n")
        stream.write(b"SQL participant preparation failed phase=locks\n")
        stream.write(b"SQL native lock recovery failed phase=lookup resolving=false\n")
        stream.write(b"SQL native lock recovery failed phase=lookup resolving=secret\n")
        stream.write(marker + b"admit err=Incomplete")
    failure = _StatementFailure("document", "released", response, start)
    assert not failure.retry_capture
    assert str(failure) == (
        "document released HTTP 409 SQLSTATE 40003 "
        "(observed=scoped/session/DeadlineExceeded, "
        "observed=scoped/session_reject_native/MetadataMutationOutcomeUnknown, "
        "observed=scoped/session_scope/LockOwnerBusy, "
        "observed=lock/lookup/false, observed=participant/locks)"
    )


def test_unconfirmed_diagnostics_pair_only_new_complete_local_errors(tmp_path):
    from retained_statement_qualification import _StatementFailure

    response = SimpleNamespace(
        status_code=409,
        json=lambda: {"code": "40003", "message": "private", "retryable": True},
    )
    marker = b"SQL transaction failure unconfirmed statement="
    file = tmp_path / "log"
    rotated = tmp_path / "rotated"
    paths = (file, rotated)
    for path in paths:
        path.write_bytes(marker + b"Stale cleanup=Private\n")
    start = tuple(log_positions(paths))
    rotated.rename(tmp_path / "old")
    rotated.write_bytes(marker + b"Rotated cleanup=Private\n" * 10)
    with file.open("ab") as stream:
        stream.write(marker + b"TooOld cleanup=Private\n" + b"x" * 65536 + b"\n")
        stream.write(marker + b"Bad cleanup=Private header\n")
        stream.write(b"query=" + marker + b"Injected cleanup=Private\n")
        stream.write(marker + b"LockOwnerBusy cleanup=MembershipChangeFenced\r\n")
        stream.write(
            b"SQL command outcome unconfirmed cause=Private finish=none entered=other\n"
        )
        stream.write(
            b"SQL command outcome unconfirmed cause=Private finish=none entered=false sql=private\n"
        )
        stream.write(
            b"SQL command outcome unconfirmed cause=SqlMutationOutcomeUnknown finish=ReadUnavailable entered=true\n"
        )
        stream.write(marker + b"Incomplete cleanup=Private")
    failure = _StatementFailure("document", "capture", response, start)
    assert not failure.retry_capture
    assert str(failure) == (
        "document capture HTTP 409 SQLSTATE 40003"
        " (cause=SqlMutationOutcomeUnknown finish=ReadUnavailable entered=true,"
        " statement=LockOwnerBusy cleanup=MembershipChangeFenced)"
    )


_INITIAL_REFUSAL = {
    "code": "53300",
    "message": (
        "A consistent SQL statement read is temporarily unavailable."
        " Retry the complete statement after a bounded delay."
    ),
    "transaction_status": "failed",
    "retryable": True,
}


@pytest.mark.parametrize(
    "change",
    [
        {"retryable": 1},
        {"retryable": False},
        {"code": "40001"},
        {"message": _INITIAL_REFUSAL["message"] + " additional content"},
        {"transaction_status": None},
        {"transaction_id": "private"},
        {"session_id": "private"},
        {"reconciliation_id": "private"},
        {"mutation_outcome": "unknown"},
        {"admission_outcome": "admitted"},
        {"status": "committed"},
        {"catalog_receipt": {}},
        {"ddl_receipt": {}},
        {"rows": []},
        {"columns": []},
        {"rows_affected": 0},
        {"command_tag": "SELECT"},
    ],
)
def test_voter_capture_rejects_ambiguous_admission_diagnostics(change):
    from retained_statement_qualification import _StatementFailure

    response = SimpleNamespace(status_code=503, json=lambda: _INITIAL_REFUSAL | change)
    failure = _StatementFailure("document", "capture", response)
    assert not failure.retry_capture
    assert "private" not in str(failure) and "additional content" not in str(failure)


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "exhausted",
        "deadline",
        "delayed_retry",
        "set",
        "stale",
        "rollback",
        "close",
        "reuse_connection",
        "reuse_transaction",
        "fresh",
        "retained",
        "released",
        "transition",
    ],
)
def test_voter_initial_capture_retry_ends_before_transition(
    monkeypatch, caplog, mode, backend, fault
):
    import retained_statement_qualification as reader

    caplog.set_level("INFO", logger=reader.__name__)
    evidence = migration.Evidence(backend, mode)
    evidence.record("backup", sha256="8" * 64)
    case = migration.Workload(mode, rows={"a": {"body": "before"}})
    after = {"a": {"body": "after"}}
    attempts = []
    transitions = []
    pauses = []
    now = 0
    monkeypatch.setattr(reader, "monotonic", lambda: now)

    def pause(delay):
        nonlocal now
        pauses.append(delay)
        now += 31 if fault == "delayed_retry" else delay

    monkeypatch.setattr(reader, "sleep", pause)

    def reply(status=200, **data):
        return SimpleNamespace(status_code=status, json=lambda: data)

    def connection():
        return "private-" + str(1 if fault == "reuse_connection" else len(attempts))

    def post(url, *, json, **_):
        nonlocal now
        if url == "owner/sql/connections":
            assert not transitions
            if attempts:
                assert attempts[-1] == ["BEGIN", "SET", "capture", "ROLLBACK", "close"]
            attempts.append([])
            return reply(connection_id=connection())
        if url == "owner/sql":
            assert json["connection_id"] == connection()
        else:
            assert url == "other/sql" and "connection_id" not in json
        phase = json["statement"].split()[0]
        if phase == "SELECT":
            if not transitions:
                phase = "capture"
            elif url == "other/sql":
                phase = "fresh"
            else:
                phase = "released" if "ROLLBACK" in attempts[-1] else "retained"
        attempts[-1].append(phase)
        if phase.lower() == fault:
            return reply(503, **_INITIAL_REFUSAL)
        if phase == "capture":
            if fault == "stale":
                return reply(409, code="40001", retryable=True)
            if fault == "deadline":
                now = 30
            if len(attempts) == 1 or fault == "exhausted":
                return reply(503, **_INITIAL_REFUSAL)
        if phase == "ROLLBACK":
            return reply(command_tag="ROLLBACK", transaction_status="idle")
        if phase in ("fresh", "released"):
            return reply(transaction_status="idle", rows=[["a", "after"]])
        transaction = 1 if fault == "reuse_transaction" else len(attempts)
        return reply(
            transaction_status="in_transaction",
            session_id=f"private-tx-{transaction}",
            rows=[["a", "before"]],
        )

    def close(url, **_):
        assert url == "owner/sql/connections/" + connection()
        attempts[-1].append("close")
        return reply(503, **_INITIAL_REFUSAL) if fault == "close" else reply()

    def run():
        with reader.voter_statement(
            SimpleNamespace(post=post, delete=close),
            (5, "owner"),
            case,
            case.rows,
            after,
            evidence=evidence,
            step="reader_rewrap",
        ) as compare:
            transitions.append(True)
            if fault == "transition":
                raise reader._StatementFailure(
                    mode, "capture", reply(503, **_INITIAL_REFUSAL)
                )
            compare(4, "other")

    if fault:
        with pytest.raises(AssertionError) as failure:
            run()
        assert "reader_rewrap" not in evidence.observations
        if fault in ("rollback", "close"):
            assert "capture HTTP 503 SQLSTATE 53300 (consistent_read)" in str(
                failure.value
            )
            assert f" {fault} HTTP 503" in failure.value.__notes__[0]
        if fault == "exhausted":
            assert failure.value.__notes__ == ["Initial reader attempts=3"]
    else:
        run()
        assert "reader_rewrap" in evidence.observations
        assert "initial capture attempts=2" in caplog.text
    assert "private" not in caplog.text
    assert all(attempt[-1] == "close" for attempt in attempts)
    if fault in ("deadline", "stale", "set", "rollback", "close"):
        assert len(attempts) == 1 and not pauses
    elif fault == "delayed_retry":
        assert len(attempts) == 1 and pauses == [1]
    elif fault == "exhausted":
        assert len(attempts) == 3 and pauses == [1, 1]
    else:
        assert len(attempts) == 2 and pauses == [1]
    if fault in (None, "transition", "fresh", "retained", "released"):
        assert transitions == [True]
    else:
        assert not transitions


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
@pytest.mark.parametrize("step", ("reader_rewrap", "reader_rejoin"))
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "lost_cut",
        "stale_receiver",
        "leaked_cut",
        "released_canceled",
        "closed",
        "restart",
        "budget",
        "unsafe_code",
        "missing_comparison",
        "same_endpoint",
        "replaced_transaction",
        "mutable_before",
        "retry_retained",
        "unconfirmed_rollback",
    ],
)
def test_retained_voter_statement_preserves_one_cut_and_releases_it(
    mode, backend, step, fault
):
    from retained_statement_qualification import voter_statement

    workload = migration.Workload(mode)
    evidence = migration.Evidence(backend, mode)
    evidence.record("backup", sha256="8" * 64)
    old = workload.rows | {"new": workload.later}
    if step == "reader_rewrap":
        gateway, receiver = 5, 4
        new = old | {"new": {"body": "replacement"}}
    else:
        gateway, receiver = 4, 7
        old |= {"sentinel": {"body": "checkpoint"}}
        new = old | {"sentinel": {"body": "replacement"}} | migration.range_rows("late")
    calls = []
    active = {"transaction_status": "in_transaction", "session_id": "retained-id"}
    idle = {"transaction_status": "idle"}

    def reply(status=200, **data):
        return SimpleNamespace(status_code=status, json=lambda: data)

    def post(url, *, json, timeout, allow_redirects, headers=None):
        assert timeout == (5, 35) and not allow_redirects
        if url == "survivor/sql/connections":
            assert not calls and not json and not headers
            calls.append("open")
            return reply(connection_id="held")
        query = json["statement"]
        if url == "receiver/sql":
            assert "connection_id" not in json
            assert headers == {"x-antfly-timeout-ms": "30000"}
            calls.append("fresh")
            image = old if fault == "stale_receiver" else new
            status = idle
        else:
            assert url == "survivor/sql" and json["connection_id"] == "held"
            assert not headers
            if not query.startswith("SELECT"):
                calls.append(query)
                if query.startswith("SET") and fault in ("unsafe_code", "budget"):
                    code = "0A000" if fault == "budget" else "42P01\n" + min(old)
                    return reply(400, code=code, message=min(old))
                if query == "ROLLBACK" and fault == "budget":
                    return reply(400, code="25P02", message=min(old))
                if query == "ROLLBACK":
                    tag = "COMMIT" if fault == "unconfirmed_rollback" else "ROLLBACK"
                    return reply(command_tag=tag, **idle)
                return reply(**active)
            if "ROLLBACK" in calls:
                calls.append("released")
                if fault == "released_canceled":
                    return reply(
                        400,
                        code="57014",
                        message="The SQL operation was canceled or its deadline expired. "
                        "Reduce the operation's work or choose a suitable deadline.",
                        retryable=True,
                        **idle,
                    )
                image = old if fault == "leaked_cut" else new
                status = idle
            elif "fresh" in calls:
                calls.append("pinned")
                if fault == "restart":
                    return reply(409, code="40001", retryable=True)
                if fault == "retry_retained" and calls.count("pinned") == 1:
                    return reply(
                        503,
                        code="53300",
                        message="A consistent SQL statement read is temporarily unavailable.",
                        transaction_status="failed",
                        retryable=True,
                    )
                image = new if fault == "lost_cut" else old
                status = active
                if fault == "replaced_transaction":
                    status = active | {"session_id": "recaptured"}
            else:
                calls.append("capture")
                image = old
                status = active
        assert ("_doc->>'body'" in query) == (mode == "document")
        assert all("'" + key + "'" in query for key in new)
        return reply(rows=[[k, image[k]["body"]] for k in sorted(image)], **status)

    def close(url, *, timeout, allow_redirects):
        assert url == "survivor/sql/connections/held"
        assert timeout == (5, 35) and not allow_redirects
        calls.append("close")
        if fault == "budget":
            return reply(400, code="25001", message=min(old))
        return reply(409 if fault == "closed" else 204)

    def run():
        client = SimpleNamespace(post=post, delete=close)
        with voter_statement(
            client,
            (gateway, "survivor"),
            workload,
            old,
            new,
            evidence=evidence,
            step=step,
        ) as compare:
            calls.append("replacement")
            if fault == "mutable_before":
                rewritten = "sentinel" if step == "reader_rejoin" else "new"
                old[rewritten] = new[rewritten]
            if fault == "retry_retained":
                # Even a caller that catches the failed comparison must
                # not be able to obtain evidence from a second snapshot.
                with pytest.raises(AssertionError, match="retained HTTP 503"):
                    compare(receiver, "receiver")
            if fault == "same_endpoint":
                compare(receiver, "survivor")
            elif fault != "missing_comparison":
                compare(receiver, "receiver")

    if fault:
        with pytest.raises(AssertionError) as failed:
            run()
        assert step not in evidence.observations
        if fault in ("budget", "unsafe_code"):
            state = "0A000" if fault == "budget" else "unknown"
            assert str(failed.value) == f"{mode} set HTTP 400 SQLSTATE {state}"
        if fault == "budget":
            assert failed.value.__notes__ == [
                f"Cleanup also failed during {mode} rollback HTTP 400 SQLSTATE 25P02",
                f"Cleanup also failed during {mode} close HTTP 400 SQLSTATE 25001",
            ]
        if fault == "restart":
            assert str(failed.value) == f"{mode} retained HTTP 409 SQLSTATE 40001"
        if fault == "released_canceled":
            assert str(failed.value) == (
                f"{mode} released HTTP 400 SQLSTATE 57014 (operation, transaction=idle)"
            )
            assert calls[-5:] == ["fresh", "pinned", "ROLLBACK", "released", "close"]
            assert calls.count("released") == 1
    else:
        run()
        observed = evidence.observations[step]
        assert observed["gateway"] == gateway and observed["receiver"] == receiver
        assert observed["before_rows"] == len(old)
        assert observed["fresh_rows"] == len(new)
        assert observed["rewritten_rows"] == 1
        assert observed["retained_sha256"] == observed["before_sha256"]
        assert observed["released_sha256"] == observed["fresh_sha256"]
        assert observed["before_sha256"] != observed["fresh_sha256"]
        if step == "reader_rejoin":
            assert observed["baseline_sha256"] == canonical_json_sha256(
                [[k, old[k]["body"]] for k in sorted(old) if k != "sentinel"]
            )
        encoded = json.dumps(observed)
        for row in (*old.values(), *new.values()):
            assert row["body"] not in encoded
        assert all(json.dumps(k) not in encoded for k in new)
        assert "SELECT" not in encoded and "held" not in encoded
        assert "retained-id" not in encoded
        assert calls == [
            "open",
            "BEGIN",
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
            "capture",
            "replacement",
            "fresh",
            "pinned",
            "ROLLBACK",
            "released",
            "close",
        ]
    assert calls.count("open") == calls.count("ROLLBACK") == calls.count("close") == 1
    assert calls[-1] == "close"
    if fault in ("restart", "retry_retained"):
        assert calls.count("pinned") == 1
        assert calls.count("fresh") == 1


def _reader_reply(status=200, **body):
    return SimpleNamespace(
        status_code=status, json=lambda: body, text=json.dumps(body), headers={}
    )


@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
@pytest.mark.parametrize(
    "reply", ("accepted", "unknown", "timeout", "rejected", "existing", "unresolved")
)
def test_replacement_requires_clear_matching_metadata_in_one_poll(
    backend, reply, monkeypatch
):
    from contextlib import ExitStack

    import test_backup_restore as backup
    import test_scaling

    pending, unsafe, removed, unavailable = set(), set(), set(), set()
    mismatch = {}
    puts = []
    admins = ["first", "second", "third"]
    groups = {31, 32}

    def snapshot(peer, **_):
        return {
            "stores": [{"node_id": 7}],
            "reallocation_request": {"request_id": 9} if peer in pending else None,
            "placement_intents": [
                {
                    "record": {"group_id": group, "local_node_id": node},
                    "serving_state": "serving",
                }
                for group in groups
                for node in (4, 5, 7)
                if not (peer in removed and group == 32 and node == 7)
            ],
        }

    def progress(url, **_):
        peer = admins.index(url.split("/", 1)[0])
        if peer in unavailable:
            raise backup.requests.Timeout()
        status = {
            "node_id": 6,
            "type": "remove",
            "phase": "complete"
            if (puts and reply not in ("rejected", "unresolved")) or reply == "existing"
            else "active",
            "safe_to_terminate": peer not in unsafe,
            "pending_groups": [],
        }
        if peer == 1:
            status.update(mismatch)
        return SimpleNamespace(ok=True, json=lambda: status)

    def submit(urls, method, path, **kwargs):
        puts.append((method, path))
        assert puts == [("PUT", "/internal/v1/nodes/6/shutdown")]
        if reply == "timeout":
            raise backup.requests.Timeout()
        response = backup.requests.Response()
        response.status_code = {"unknown": 503, "unresolved": 503, "rejected": 409}.get(
            reply, 202
        )
        response._content = b""
        test_scaling._raise_for_metadata_mutation(response, operation="replace")

    frontend = ("replacement", None, object())
    cluster = SimpleNamespace(
        backend=backend,
        data_node_ids=range(4, 7),
        metadata_admin_urls=admins,
        metadata_snapshot=snapshot,
        additional_data_frontend=lambda **_: nullcontext(frontend),
        _enroll_store_roots=lambda nodes: None,
        debug_logs=lambda: "",
    )
    drain = backup._VoterDrain(cluster, groups)
    drain.diagnostics = lambda: ""

    def poll(predicate, *, timeout_s, **_):
        if timeout_s == 30:
            return predicate()
        assert timeout_s == 120
        assert puts and reply != "rejected"
        for change in (
            {"node_id": 5},
            {"type": "restart"},
            {"phase": "not_found"},
            {"pending_groups": [32]},
        ):
            mismatch.update(change)
            assert not predicate()
            assert not drain.placements
            mismatch.clear()
        # Serving replacement and zero shutdown debt can precede the
        # replicated clear. Rotating the lagging peer must not combine
        # receipts from different polls into one successful handoff.
        for delayed, peer in (
            (pending, 0),
            (pending, 1),
            (unavailable, 2),
            (removed, 1),
            (unsafe, 0),
        ):
            delayed.add(peer)
            assert not predicate()
            assert not drain.placements
            delayed.clear()
        return predicate()

    monkeypatch.setattr(backup, "wait_until", poll)
    monkeypatch.setattr(backup.requests, "get", progress)
    monkeypatch.setattr(backup, "internal_service_headers", lambda: {})
    monkeypatch.setattr(test_scaling, "_metadata_mutation_once", submit)
    with ExitStack() as stack:
        if reply in ("rejected", "unresolved"):
            expected = (
                pytest.raises(test_scaling.MetadataMutationRejected)
                if reply == "rejected"
                else pytest.raises(
                    pytest.fail.Exception, match="submission error: HTTPError"
                )
            )
            with expected:
                drain.replace_voter(stack, 0, 6)
            assert len(puts) == 1
            assert not drain.placements
            return
        assert drain.replace_voter(stack, 0, 6) == frontend
    assert len(puts) == (0 if reply == "existing" else 1)
    assert drain.placements == [
        [[group, node] for group in sorted(groups) for node in (4, 5, 7)]
    ]


@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
@pytest.mark.parametrize(
    "fault, reason",
    [
        ("cleartext", "cleartext found"),
        ("drain", "voter drain failed"),
        ("quorum", "lost surviving quorum"),
        ("drained-cleartext", "cleartext found"),
        (None, "reached stopped plan"),
    ],
)
def test_relational_rewrap_recovers_and_drains_before_planning(
    tmp_path, monkeypatch, backend, fault, reason
):
    import signal
    from unittest.mock import Mock

    import voter_qualification as voter

    workload = migration.Workload("relational")
    case = voter.Migration(
        workload, migration.Evidence(backend, "relational"), tmp_path
    )
    case.cancelled_groups = {}
    root = tmp_path / "cluster"
    replica = root / "data-4-replicas"
    staged = replica / "group-42/table-db/indexes/by_body/wal/index.tmp-7"
    staged.parent.mkdir(parents=True)
    marker = b"private relational value"
    staged.write_bytes(marker if fault == "cleartext" else b"staged")
    published = staged.with_name("index")
    published.write_bytes(b"published")
    original, writer = Mock(), Mock()
    original.poll.return_value = writer.poll.return_value = None
    controller = Mock()
    target = SimpleNamespace(
        backend=backend,
        root=root,
        _data_volume=lambda node: root,
        process_env={f"ANTFLY_{backend.upper()}_PRIMARY_KEYRING": root / "before"},
        data_node_ids=(4, 5, 6),
        data_procs=[original, Mock(), Mock()],
        data_api_urls=("owner", "survivor", "other"),
        data_log_paths=(),
    )
    calls = []
    fresh = object()

    def observe():
        owner = target.data_procs[0]
        calls.append("original" if owner is original else "recovered")
        return fresh if owner is writer else object()

    def restart(*, metadata, index):
        assert not metadata and index == 0
        original.kill.assert_called_once()
        original.wait.assert_called_once()
        calls.append("restart")
        # Only the native owner may reconcile unpublished state.
        assert staged.read_bytes() == b"staged"
        staged.unlink()
        target.data_procs[index] = writer

    def drain(*, timeout):
        assert timeout > 0 and controller.before is fresh
        writer.send_signal.assert_called_once_with(signal.SIGTERM)
        writer.kill.assert_not_called()
        calls.append("drain")
        if fault == "drained-cleartext":
            published.write_bytes(marker)
        return 1 if fault == "drain" else 0

    def read(cluster, topology, rows, *, voters=None, consistency):
        assert cluster is target and topology == (1, {42}) and rows == workload.rows
        assert consistency == "read_index"
        if voters is None:
            assert target.data_procs[0] is writer
            calls.append("all")
        else:
            assert voters == (1, 2)
            calls.append("quorum")
            if fault == "quorum" and writer.wait.called:
                raise AssertionError("lost surviving quorum")

    def plan(cluster, stopped, *args, **kwargs):
        assert cluster is target and stopped == replica and controller.before is fresh
        calls.append("plan")
        raise AssertionError("reached stopped plan")

    target.restart_crashed_node = restart
    writer.wait.side_effect = drain
    controller.observe.side_effect = observe
    monkeypatch.setattr(voter, "_RollingRewrap", lambda *args: controller)
    monkeypatch.setattr(voter, "keyring", lambda path, key_id: path)
    monkeypatch.setattr(voter, "voter_statement", lambda *args, **kw: nullcontext())
    monkeypatch.setattr(voter.backup, "_assert_group_local_rows", read)
    monkeypatch.setattr(voter.backup, "_rewrap_stopped_groups", plan)
    with pytest.raises(AssertionError, match=reason):
        case._roll(target, None, (1, {42}), workload.rows, [marker], None, set(), {})
    expected = ["original", "quorum"]
    if fault != "cleartext":
        expected.extend(["restart", "all", "recovered", "drain"])
        if fault != "drain":
            expected.append("quorum")
    if fault is None:
        expected.append("plan")
    assert calls == expected


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
@pytest.mark.parametrize("fault", ("capture", "rewrap"))
def test_surviving_reader_precedes_peer_rewrap_and_unwinds_on_failure(
    tmp_path, monkeypatch, mode, backend, fault
):
    import voter_qualification as voter

    workload = migration.Workload(mode)
    rows = workload.rows | {"new": workload.later}
    evidence = migration.Evidence(backend, mode)
    case = voter.Migration(workload, evidence, controller=tmp_path)
    case.cancelled_groups = {}
    root = tmp_path / "cluster"
    (root / "data-4-replicas").mkdir(parents=True)
    target = SimpleNamespace(
        backend=backend,
        root=root,
        _data_volume=lambda node: root,
        process_env={f"ANTFLY_{backend.upper()}_PRIMARY_KEYRING": root / "before"},
        data_node_ids=range(4, 7),
        data_api_urls=["stopped", "survivor", "other"],
        data_log_paths=(),
    )
    calls = []

    def post(url, *, json, **_):
        if url == "survivor/sql/connections":
            calls.append("open")
            return _reader_reply(connection_id="held")
        assert url == "survivor/sql" and json["connection_id"] == "held"
        phase = json["statement"].split()[0]
        calls.append(phase)
        if phase == "SELECT" and fault == "capture":
            return _reader_reply(403, code="42501")
        if phase == "ROLLBACK":
            return _reader_reply(command_tag=phase, transaction_status="idle")
        return _reader_reply(
            transaction_status="in_transaction",
            session_id="pinned",
            rows=[[key, rows[key]["body"]] for key in sorted(rows)],
        )

    def close(url, **_):
        assert url == "survivor/sql/connections/held"
        calls.append("close")
        return _reader_reply(204)

    def rewrap(cluster, replica, *args, **kwargs):
        assert cluster is target and replica == root / "data-4-replicas"
        calls.append("rewrap")
        raise RuntimeError("interrupted peer rewrap")

    monkeypatch.setattr(case, "_stop_for_rewrap", lambda *a: calls.append("stop"))
    monkeypatch.setattr(voter, "keyring", lambda path, key_id: path)
    monkeypatch.setattr(voter.backup, "assert_voter_no_cleartext", lambda *a: None)
    monkeypatch.setattr(voter.backup, "_rewrap_stopped_groups", rewrap)
    session = SimpleNamespace(post=post, delete=close)
    expected = ["stop", "open", "BEGIN", "SET", "SELECT"]
    if fault == "capture":
        failure = pytest.raises(AssertionError, match="capture HTTP 403")
    else:
        expected.append("rewrap")
        failure = pytest.raises(RuntimeError, match="interrupted peer rewrap")
    with failure:
        case._roll(target, session, (1, {42}), rows, [], None, set(), {})
    assert calls == [*expected, "ROLLBACK", "close"]
    assert not evidence.observations


def test_remote_raft_readers_require_consistent_leadership_before_dispatch():
    from retained_statement_qualification import raft_reader_authority

    def report(leader=8, term=12):
        return {
            "stores": [
                dict(
                    store_id=node,
                    group_statuses=[
                        dict(
                            group_id=7,
                            local_voter=True,
                            local_leader=node == leader,
                            raft_term=term,
                            raft_applied_index=9,
                        )
                    ],
                )
                for node in (8, 9, 10)
            ],
            "merged_group_statuses": [
                dict(group_id=7, leader_store_id=leader, leader_known=True)
            ],
        }

    def read(other):
        return raft_reader_authority([report(), other, report()], 7, {8, 9, 10})

    assert read(report()) == (8, 12)
    for other in (None, report(leader=9), report(term=11)):
        assert read(other) is None
    for change in (
        dict(local_voter=False),
        dict(local_leader=True),
        dict(raft_term=13),
        dict(raft_applied_index=0),
        dict(transition_pending=True),
        dict(joint_consensus=True),
    ):
        stale = report()
        stale["stores"][1]["group_statuses"][0].update(change)
        assert read(stale) is None
    stale = report()
    stale["merged_group_statuses"][0]["leader_store_id"] = 9
    assert read(stale) is None
    stale = report()
    stale["stores"][1]["store_id"] = 8
    assert read(stale) is None


@pytest.mark.parametrize(
    "fault", [None, "admit", "capture", "cancel", "next", "denied", "uncertain"]
)
def test_remote_sql_warmup_polls_only_before_owner_dispatch(fault):
    import test_remote_document_revocation as remote

    reads = remote._RemoteReads()
    case = migration.Workload("document")
    calls = []

    def fetch():
        calls.append("read")
        if fault in ("admit", "capture", "cancel", "next"):
            payload = json.dumps({"operation": fault}).encode()
            reads.observe(0, "/retained-read", payload)
        return _reader_reply(
            403 if fault == "denied" else 503,
            code="40003" if fault == "uncertain" else "53300",
            message="A consistent SQL statement read is temporarily unavailable.",
            transaction_status="idle",
            retryable=True,
        )

    if fault:
        with pytest.raises(AssertionError):
            reads.initial(case, fetch)
    else:
        assert reads.initial(case, fetch) is None
    assert calls == ["read"]


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize(
    "fault", [None, "lag", "cancel", "unknown", "denied", "partial", "wrong_page"]
)
def test_remote_fresh_read_waits_for_owners_without_replaying_sql(
    monkeypatch, mode, fault
):
    import test_remote_document_revocation as remote

    case = migration.Workload(mode)
    target = min(case.rows)
    updated = replace(case, rows=case.rows | {target: case.later})
    topology, owners = (1, {8}), {4, 6, 7}
    cluster = SimpleNamespace(
        data_node_ids=range(4, 8),
        data_urls=["a", "b", "c", "d"],
        last_metadata_snapshots=[{}],
    )
    reads = remote._RemoteReads()
    reads.traffic[0] = []
    path = "/internal/v1/groups/8/tables/private/retained-read"
    calls = []

    def ready(
        owner, snapshot, urls, placement, docs, *, rosters, consistency, timeout_s
    ):
        calls.append("barrier")
        assert owner is cluster and snapshot is cluster.last_metadata_snapshots[0]
        assert urls == cluster.data_urls and placement == topology
        assert docs == {target: case.later} and rosters == {8: owners}
        assert consistency == "read_index" and 0 < timeout_s <= 5
        if fault == "lag":
            raise AssertionError("replica unavailable")

    def rpc(operation, status, body):
        reads.observe(0, path, json.dumps({"operation": operation}).encode())
        reads.traffic[0].append(("POST", path, status, None))
        reads.observe(0, path, body, reply_status=status)

    def match(route, body):
        if reads.exchange.operation == "next" and route == path:
            calls.append("page")
            return body == b"exact rows"
        return False

    def fetch():
        calls.append("sql")
        rpc("admit", 200, b"")
        if fault in ("cancel", "unknown", "denied"):
            reason = b"ReadUnavailable" if fault == "cancel" else target.encode()
            rpc("capture", 403 if fault == "denied" else 503, reason)
            rpc("cancel", 200, b"")
        else:
            rpc("capture", 200, b"")
            rpc(
                "next",
                503 if fault == "partial" else 200,
                target.encode() if fault else b"exact rows",
            )
        if fault:
            return _reader_reply(
                403 if fault == "denied" else 409,
                code="42501" if fault == "denied" else "40001",
                message=case.later["body"],
                retryable=True,
            )
        return _reader_reply(rows=[[row["body"]] for row in updated.rows.values()])

    monkeypatch.setattr(remote, "_assert_local_rows_at", ready)
    with pytest.raises(AssertionError) if fault else nullcontext() as reason:
        result = remote._fresh_after_overwrite(
            cluster, topology, owners, target, updated, reads, match, fetch
        )
        remote.statements.allowed(updated, result)
    expected = ["barrier"] if fault == "lag" else ["barrier", "sql"]
    if fault in (None, "wrong_page"):
        expected.append("page")
    assert calls == expected
    if fault and fault != "lag":
        diagnostic = str(reason.value) + "".join(reason.value.__notes__)
        assert ("42501" if fault == "denied" else "40001") in diagnostic
        assert target not in diagnostic and case.later["body"] not in diagnostic
        assert ("ReadUnavailable" in diagnostic) is (fault == "cancel")


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "refreshed",
        "served",
        "unauthenticated",
        "wrong_code",
        "leak",
        "stale",
        "uncertain",
    ],
)
def test_held_sql_grant_withdrawal_requires_the_open_transaction(
    monkeypatch, mode, fault
):
    import retained_statement_qualification as readers

    case = migration.Workload(mode)
    updated = replace(case, rows=case.rows | {min(case.rows): case.later})
    issued = {"transaction_status": "in_transaction", "session_id": "tx"}
    calls = []

    def rows(image):
        return [[row["body"]] for row in image.rows.values()]

    def post(url, *, json, allow_redirects, **options):
        assert not allow_redirects and session.headers["Authorization"] == "Bearer test"
        if url == "owner/sql/connections":
            assert not calls
            calls.append("open")
            return _reader_reply(connection_id="bound")
        assert url == "owner/sql" and json["connection_id"] == "bound"
        query = json["statement"]
        if query == "ROLLBACK":
            calls.append("rollback")
            return _reader_reply(transaction_status="idle", command_tag="ROLLBACK")
        if query == "BEGIN" or query.startswith("SET "):
            return _reader_reply(**issued)
        assert query == f'SELECT "body" FROM "{case.table}"'
        if "withdraw" in calls:
            calls.append("denied")
            if fault == "served":
                return _reader_reply(rows=rows(case), **issued)
            return _reader_reply(
                401 if fault == "unauthenticated" else 403,
                code="40001" if fault == "wrong_code" else "42501",
                message=case.later["body"] if fault == "leak" else "forbidden",
            )
        calls.append("read")
        changed = "overwrite" in calls and fault == "refreshed"
        return _reader_reply(rows=rows(updated if changed else case), **issued)

    def close(url, **options):
        assert url == "owner/sql/connections/bound"
        calls.append("close")
        return _reader_reply(204)

    def admin(method, path, **options):
        if method == "DELETE":
            assert path == f"/permissions?resource={case.table}&resourceType=table"
            calls.append("withdraw")
            return _reader_reply(204)
        assert method == "POST" and path == "/sql"
        assert "connection_id" not in options["json"]
        calls.append("control")
        if fault == "uncertain":
            return _reader_reply(409, code="40003", message=case.later["body"])
        return _reader_reply(rows=rows(case if fault == "stale" else updated))

    session = SimpleNamespace(post=post, delete=close, headers={})
    monkeypatch.setattr(
        readers, "requests", SimpleNamespace(Session=lambda: nullcontext(session))
    )
    api = SimpleNamespace(
        url="owner", request_raw=admin, post=lambda *args: calls.append("regrant")
    )
    with pytest.raises(AssertionError) if fault else nullcontext() as failure:
        with readers.revocable_statement(
            api, "/permissions", case, updated, {"encoded": "test"}
        ):
            calls.append("overwrite")
    expected = ["open", "read", "overwrite", "read"]
    if fault != "refreshed":
        expected += ["withdraw", "denied"]
        if fault in (None, "stale", "uncertain"):
            expected.append("control")
        if fault == "uncertain":
            assert "admin_control HTTP 409 SQLSTATE 40003" in str(failure.value)
            assert case.later["body"] not in str(failure.value)
        expected.append("regrant")
    assert calls == [*expected, "rollback", "close"]


@pytest.mark.parametrize("stop", ["capture", "resume", "deadline"])
def test_standby_control_does_not_accept_a_late_or_withdrawn_page(monkeypatch, stop):
    from retained_statement_qualification import StandbyPage

    case = migration.Workload("document")
    held = StandbyPage("primary", case, {"remote_snapshot": "native2:old"})
    rows = case.rows | {"later": case.later}
    requests = []
    monkeypatch.setattr(migration.time, "monotonic", lambda: 100 + len(requests))

    def post(url, *, json, timeout, **options):
        requests.append(timeout)
        keys = sorted(rows)[1:] if "remote_snapshot" in json else [min(rows)]
        hits = [{"_id": k, "_source": rows[k], "_sort": [k]} for k in keys]
        return _reader_reply(
            responses=[{"remote_snapshot": "native2:fresh", "hits": {"hits": hits}}]
        )

    reader = SimpleNamespace(session=SimpleNamespace(post=post), api_url="promoted")
    limits = dict(max_rows=2, max_bytes=2048, memory_bytes=4 << 20, concurrency=1)
    boundary = {"capture": 1, "resume": 2, "deadline": None}[stop]
    with (
        pytest.raises(
            RecoveryDeadlineExceeded if boundary is None else InterruptedError
        ),
        operation_control.admitted(
            102 if boundary is None else 103,
            limits,
            cancelled=lambda: len(requests) == boundary,
        ),
    ):
        held.assert_current(reader, case)
        pytest.fail("accepted a late or withdrawn control page")
    assert requests == {"capture": [3], "resume": [3, 2], "deadline": [2, 1]}[stop]


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize("endpoint", ["primary", "promoted"])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_cut",
        "token",
        "source",
        "reused_cut",
        "stale",
        "warmed_account",
        "current_wrong_denial",
        "current_header",
        "current_version",
        "current_profile",
        "fresh_allowed",
        "fresh_disclosed",
    ],
)
def test_withdrawn_page_requires_auth_denial_and_fresh_sibling_cut(
    monkeypatch, mode, endpoint, fault
):
    import retained_statement_qualification as readers

    case = migration.Workload(mode)
    first = min(case.rows)
    cut = {"remote_snapshot": "native2:old", "search_after": [first]}
    page = readers.StandbyPage("primary", case, cut)
    calls = []
    authorized = []
    first_requests = []

    def session():
        def post(url, *, json, allow_redirects, **options):
            assert (
                not allow_redirects and url == f"{endpoint}/tables/{case.table}/query"
            )
            calls.append(current.headers["Authorization"])
            if len(calls) == 1:
                assert json == cut
                if fault == "missing_cut":
                    return _reader_reply(
                        409, error="retained_query_snapshot_unavailable"
                    )
                if fault == "token":
                    return _reader_reply(401, opaque=cut["remote_snapshot"])
                if fault == "source":
                    return _reader_reply(401, debug=case.later["body"])
                return _reader_reply(401, error="unauthorized")
            if len(calls) == 4:
                assert [json] == authorized
                if fault == "warmed_account":
                    return _reader_reply(200, responses=[])
                if fault == "current_wrong_denial":
                    return _reader_reply(
                        409, error="retained_query_snapshot_unavailable"
                    )
                if fault == "current_profile":
                    return _reader_reply(401, profile={"count": len(case.rows)})
                denied = _reader_reply(401, error="unauthorized")
                if fault == "current_header":
                    denied.headers["X-Detail"] = json["remote_snapshot"]
                if fault == "current_version":
                    denied.headers["x-antfly-version"] = "v1"
                return denied
            if len(calls) == 5:
                assert [json] == first_requests
                if fault == "fresh_allowed":
                    return _reader_reply(200, responses=[])
                if fault == "fresh_disclosed":
                    return _reader_reply(401, debug=case.later["body"])
                return _reader_reply(401, error="unauthorized")
            token = "native2:old" if fault == "reused_cut" else "native2:fresh"
            rows = case.rows | {"later": case.later}
            if len(calls) == 2:
                assert "remote_snapshot" not in json
                first_requests.append(json)
                keys = [first]
            else:
                assert json["remote_snapshot"] == token
                authorized.append(json)
                keys = sorted(case.rows if fault == "stale" else rows)[1:]
            hits = [{"_id": k, "_sort": [k], "_source": rows[k]} for k in keys]
            return _reader_reply(
                responses=[{"remote_snapshot": token, "hits": {"hits": hits}}]
            )

        current = SimpleNamespace(headers={}, post=post)
        return nullcontext(current)

    monkeypatch.setattr(readers, "requests", SimpleNamespace(Session=session))
    with pytest.raises(AssertionError) if fault else nullcontext():
        responses, fresh = page.assert_withdrawn(
            SimpleNamespace(url=endpoint),
            dict(key_id=1, encoded="old"),
            dict(key_id=2, encoded="sibling"),
        )
        assert [r.status_code for r in responses] == [401, 200, 200, 401, 401]
        assert fresh.origin == endpoint and [fresh.continuation] == authorized
    expected = ["Bearer old"]
    if fault not in ("missing_cut", "token", "source"):
        expected.append("Bearer sibling")
        if fault != "reused_cut":
            expected.append("Bearer sibling")
            if fault != "stale":
                expected.append("Bearer old")
                if fault in (None, "fresh_allowed", "fresh_disclosed"):
                    expected.append("Bearer old")
    assert calls == expected


def test_promoted_verifier_does_not_warm_the_retained_reader(monkeypatch):
    import test_standby as ha

    users = []
    replies = iter(
        [
            _reader_reply(403),
            _reader_reply(503, code="ha_mutation_not_replicated"),
            _reader_reply(409, error="StoreRootEnrollmentChanged"),
        ]
    )
    listener = SimpleNamespace(
        auth_url="auth",
        request_raw=lambda *args, **kwargs: next(replies),
        post=lambda path, body: body,
    )
    monkeypatch.setattr(ha, "AuthApi", lambda url, node: listener)
    monkeypatch.setattr(ha, "_wait_for_admin_auth", lambda url: True)
    monkeypatch.setattr(ha, "_as", lambda client, user, password: users.append(user))
    cluster = SimpleNamespace(standby=SimpleNamespace(url="promoted"))
    assert (
        ha._authenticated_promoted_writer(cluster, {"pq_key_id": "a" * 64}) is listener
    )
    assert users == ["revoked", "admin"]
    assert not list(replies)


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "origin",
        "mode",
        "membership",
        "changed_request",
        "reader",
        "retired",
        "reader_token",
        "retired_token",
        "changed_image",
        "cold_disclosure",
        "lost_cut",
        "reissued_cut",
        "missing_row",
        "extra_row",
        "warmed_disclosure",
    ],
)
def test_promoted_reader_resumes_the_same_warm_page_after_restart(
    monkeypatch, mode, fault
):
    import retained_statement_qualification as readers

    case = next(c for c in readers.cases() if c.mode == mode)
    rows = case.rows | {"later": case.later}
    old = readers.StandbyPage("former", case, {"remote_snapshot": "native2:former"})
    warm = SimpleNamespace(url="promoted")
    cold = SimpleNamespace(url="other" if fault == "origin" else warm.url)
    retired = {"key_id": 1, "encoded": "withdrawn"}
    control = {"key_id": 2, "encoded": "sibling"}
    calls = []
    saved = []

    def listener(client, credential):
        def post(url, *, json, headers, allow_redirects, timeout):
            assert url == f"{warm.url}/tables/{case.table}/query"
            assert headers == {"Prefer": "retained-snapshot"} and not allow_redirects
            if client is cold:
                calls.append((credential["encoded"], json))
            if credential is retired:
                denied = _reader_reply(401, error="unauthorized")
                if client is cold and fault == "cold_disclosure":
                    denied.headers["X-Detail"] = json["remote_snapshot"]
                if client is cold and fault == "warmed_disclosure" and len(calls) == 3:
                    denied = _reader_reply(200, responses=[])
                return denied
            token = "native2:promoted"
            if client is cold and fault == "lost_cut":
                return _reader_reply(409, error="retained_query_snapshot_unavailable")
            if "remote_snapshot" in json:
                keys = sorted(rows)[1:]
                if client is warm:
                    saved.append(json)
                elif fault == "reissued_cut":
                    token = "native2:new"
                elif fault == "missing_row":
                    keys.pop()
                elif fault == "extra_row":
                    keys.append(keys[-1])
            else:
                keys = [min(rows)]
            hits = [{"_id": key, "_source": rows[key], "_sort": [key]} for key in keys]
            return _reader_reply(
                responses=[{"remote_snapshot": token, "hits": {"hits": hits}}]
            )

        return nullcontext(
            SimpleNamespace(session=SimpleNamespace(post=post), api_url=client.url)
        )

    monkeypatch.setattr(readers, "bearer_reader", listener)
    _, promoted = old.assert_withdrawn(warm, retired, control)
    (expected,) = saved
    if fault == "mode":
        case = next(c for c in readers.cases() if c.mode != mode)
    elif fault == "membership":
        promoted.case.rows.pop("later")
    elif fault == "changed_request":
        promoted.continuation["search_after"] = ["changed"]
    elif fault == "reader":
        control = {"key_id": 3, "encoded": "another-reader"}
    elif fault == "retired":
        retired = {"key_id": 4, "encoded": "another-withdrawn"}
    elif fault == "reader_token":
        control["encoded"] = "substituted-sibling"
    elif fault == "retired_token":
        retired["encoded"] = "substituted-withdrawn"
    elif fault == "changed_image":
        # The first row is outside the continuation. Changing both copies
        # must still fail before serving a page from a different image.
        first = min(case.rows)
        for expected_rows in (case.rows, promoted.case.rows):
            expected_rows[first]["body"] = "changed"
    with pytest.raises(AssertionError) if fault else nullcontext():
        replies = promoted.assert_reopened(cold, case, retired, control)
        assert [reply.status_code for reply in replies] == [401, 200, 401]
    count = {
        "cold_disclosure": 1,
        "lost_cut": 2,
        "reissued_cut": 2,
        "missing_row": 2,
        "extra_row": 2,
        "warmed_disclosure": 3,
        None: 3,
    }.get(fault, 0)
    assert (
        calls
        == [
            ("withdrawn", expected),
            ("sibling", expected),
            ("withdrawn", expected),
        ][:count]
    )


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "unchanged",
        "lost_replay",
        "duplicate_retry",
        "stale_index",
        "refreshed_snapshot",
        "refresh_after_rewrap",
        "reissued_token",
        "mutated_continuation",
        "mutated_expected",
        "lost_resume",
        "empty_token",
        "replay_fresh_stale",
        "rewrap_fresh_stale",
        "fenced_owner_served",
        "fenced_token_disclosed",
        "fenced_source_disclosed",
        "fenced_rewrite_disclosed",
        "fenced_header_disclosed",
        "fenced_partial",
        "promoted_reused_token",
        "promoted_unavailable",
        "promoted_fresh_stale",
        "cold_reused_token",
        "cold_wrong_conflict",
        "cold_wrong_status",
        "cold_token_disclosed",
        "cold_unavailable",
        "cold_fresh_stale",
    ],
)
def test_standby_rewrite_requires_replay_and_cold_index_removal(
    monkeypatch, mode, fault
):
    import standby_migration as seed
    import standby_qualification as standby

    workload = migration.Workload(mode)
    evidence = migration.Evidence("hot_standby", mode)
    evidence.record("backup", sha256="8" * 64)
    name = "by_body" if mode == "relational" else seed.RECOVERY_INDEX
    evidence.record("indexes", index_name=name, rows=3)
    key = sorted(workload.rows)[1]
    old = workload.rows[key]["body"]
    records = {k: (v, "1") for k, v in workload.rows.items()}
    receipt = dict(status="committed", inserted=2, deleted=0, transformed=0)
    response = SimpleNamespace(status_code=201, json=lambda: receipt)
    stages = []
    pages = []
    controls = []
    cut = "native2:before"
    first = min(workload.rows)

    def page(url, *, json, headers, timeout, allow_redirects):
        assert not allow_redirects
        assert headers == {"Prefer": "retained-snapshot"}
        endpoint, path = url.split("/", 1)
        assert path == f"tables/{workload.table}/query"
        assert json["order_by"] == [{"field": "_id"}]
        assert json["fields"] == ["body"]
        rows = workload.rows
        if pages and json.get("remote_snapshot") != cut:
            if stages:
                assert endpoint == "standby"
                phase = "cold" if "restart" in stages else "promoted"
            else:
                assert endpoint == "primary"
                phase = "replay" if len(controls) < 2 else "rewrap"
            token = "native2:" + phase
            current = {k: row for k, (row, _) in records.items()}
            if "remote_snapshot" not in json:
                controls.append((phase, "capture"))
                assert json["limit"] == 1
                keys = [first]
            else:
                controls.append((phase, "resume"))
                assert json["remote_snapshot"] == token
                assert json["search_after"] == [first]
                assert json["limit"] > len(current)
                if fault == f"{phase}_unavailable":
                    return _reader_reply(
                        409, error="retained_query_snapshot_unavailable"
                    )
                if fault == f"{phase}_fresh_stale":
                    current[key] = {"body": old}
                keys = sorted(current)[1:]
            hits = [{"_id": k, "_source": current[k], "_sort": [k]} for k in keys]
            return _reader_reply(
                responses=[{"remote_snapshot": token, "hits": {"hits": hits}}]
            )
        if "remote_snapshot" not in json:
            assert not stages and not pages
            assert endpoint == "primary" and json["limit"] == 1
            assert records[key][0]["body"] == old
            pages.append("capture")
            keys = [first]
        else:
            assert json["remote_snapshot"] == cut
            assert json["search_after"] == [first]
            assert json["limit"] > len(rows)
            if stages:
                cold = stages == ["promotion", "restart"]
                assert cold or stages == ["promotion"]
                if cold:
                    assert endpoint == "standby"
                pages.append(f"cold-{endpoint}" if cold else endpoint)
                if endpoint == "primary" and fault != "fenced_owner_served":
                    status, message = 503, {"code": "read_requires_primary"}
                    if fault == "fenced_token_disclosed":
                        message["opaque"] = cut
                    if fault == "fenced_source_disclosed":
                        message["debug"] = key
                    if fault == "fenced_rewrite_disclosed":
                        message["debug"] = records[key][0]["body"]
                    if fault == "fenced_partial":
                        message["aggregations"] = {"count": len(records)}
                elif endpoint == "standby" and fault != "promoted_reused_token":
                    status = 409
                    message = {"error": "retained_query_snapshot_unavailable"}
                    if cold:
                        if fault == "cold_reused_token":
                            status, message = 200, {"hits": [{"body": old}]}
                        elif fault == "cold_wrong_conflict":
                            message = {"error": "conflict"}
                        elif fault == "cold_wrong_status":
                            status = 503
                        elif fault == "cold_token_disclosed":
                            message["opaque"] = cut
                else:
                    status, message = 200, {"hits": [{"body": old}]}
                reply = _reader_reply(status, **message)
                if endpoint == "primary" and fault == "fenced_header_disclosed":
                    reply.headers["X-Detail"] = cut
                return reply
            assert endpoint == "primary" and records[key][0]["body"] != old
            pages.append("resume")
            if fault == "lost_resume" and pages.count("resume") == 1:
                return SimpleNamespace(status_code=503)
            if fault == "refreshed_snapshot" or (
                fault == "refresh_after_rewrap" and pages.count("resume") == 2
            ):
                rows = {k: row for k, (row, _) in records.items()}
            keys = sorted(rows)[1:]
        hits = [{"_id": k, "_source": rows[k], "_sort": [k]} for k in keys]
        result = {"remote_snapshot": cut, "hits": {"hits": hits}}
        if fault == "empty_token" and pages == ["capture"]:
            result["remote_snapshot"] = "native2:"
        if fault == "mutated_continuation" and pages.count("resume") == 1:
            json["remote_snapshot"] = result["remote_snapshot"] = "native2:new"
        if fault == "reissued_token" and pages.count("resume") == 2:
            result["remote_snapshot"] = "native2:another"
        return SimpleNamespace(status_code=200, json=lambda: {"responses": [result]})

    def promote():
        backend.api_url = "standby"
        stages.append("promotion")

    def recover(backend, patch, identity, batch, later, expected):
        writes = batch["inserts"]
        assert set(writes) == {key, later}
        assert writes[later] == expected and writes[key]["body"] != old
        records[key] = writes[key], "1" if fault == "unchanged" else "2"
        records[later] = expected, "2"
        if fault == "mutated_expected":
            workload.rows[key] = writes[key]
        return 5, records[later], response

    def replicated(cluster, table, row):
        if fault == "lost_replay" and row == key:
            return workload.rows[key]
        return records[row][0]

    def retry(batch, **options):
        assert options["key"] == "standby-recovery"
        assert batch["inserts"][key] == records[key][0]
        if fault == "duplicate_retry" and stages == ["promotion", "restart"]:
            records[key] = records[key][0], "3"
        return response

    def admin(path):
        if path == "/fence/current":
            return {
                "receipt": dict(
                    required_lsn=5, observed_lsn=5, new_timeline_id=2, new_epoch=2
                )
            }
        assert path == "/primary/status"
        return {"snapshot": {"current_lsn": 6}}

    backend = SimpleNamespace(
        session=SimpleNamespace(post=page),
        api_url="primary",
        owner=SimpleNamespace(
            primary=SimpleNamespace(node_id="primary-a"),
            standby=SimpleNamespace(
                url="standby",
                admin_get=admin,
                _check=lambda _: {"schema": {"version": 0}},
            ),
        ),
        lookup=lambda k, **_: records[k],
        batch=retry,
        restart=promote,
    )
    monkeypatch.setattr(standby.replication, "_recover_pending_standby_batch", recover)
    monkeypatch.setattr(standby.ha, "_wait_for_standby_lookup", replicated)
    monkeypatch.setattr(standby.ha, "_primary_lsn", lambda cluster: 5)
    offline = object()

    def restart(*args, volume_offline, **kwargs):
        assert volume_offline is offline
        assert stages == ["promotion"]
        stages.append("restart")

    monkeypatch.setattr(standby.replication, "_restart_promoted_receipt", restart)
    monkeypatch.setattr(migration, "wait_until", lambda check, **_: check())

    def post(url, **options):
        assert stages == ["promotion", "restart"]
        if url.endswith("/rows/mutate"):
            return SimpleNamespace(
                status_code=503, json=lambda: {"code": "ha_mutation_not_replicated"}
            )
        query = options["json"]
        body = (
            query["lower"]["values"][0]
            if mode == "relational"
            else query["full_text_search"]["match"]["text"]
        )
        found = [k for k, (row, _) in records.items() if row["body"] == body]
        if body == old:
            stages.append("retired")
            if fault == "stale_index":
                found = [key]
        result = SimpleNamespace(status_code=200, raise_for_status=lambda: None)
        if mode == "relational":
            result.text = "\n".join(
                json.dumps({"_id": k, "row": {"body": body}}) for k in found
            )
        else:
            page = {
                "status": 200,
                "resolved_indexes": [name],
                "hits": {"hits": [{"_id": k} for k in found]},
            }
            result.json = lambda: {"responses": [page]}
        return result

    monkeypatch.setattr(
        seed,
        "requests",
        SimpleNamespace(
            post=post, get=lambda *a, **kw: SimpleNamespace(status_code=404)
        ),
    )

    def run():
        updated, decision = standby._replay(backend, workload, monkeypatch, evidence)
        standby._promote(
            backend, updated, decision, None, monkeypatch, evidence, offline
        )

    if fault:
        with pytest.raises(AssertionError):
            run()
        assert "restart" not in evidence.observations
        assert pages.count("capture") == 1
        if fault in (
            "empty_token",
            "mutated_continuation",
            "mutated_expected",
            "lost_resume",
        ):
            assert "reader_replay" not in evidence.observations
            assert pages.count("resume") == (0 if fault == "empty_token" else 1)
        if fault == "replay_fresh_stale":
            assert "reader_replay" not in evidence.observations
            assert controls[-1] == ("replay", "resume")
        if fault in ("refresh_after_rewrap", "reissued_token", "rewrap_fresh_stale"):
            assert "reader_replay" in evidence.observations
            assert "reader_rewrap" not in evidence.observations
            assert controls[-1] == ("rewrap", "resume")
        if fault.startswith(("fenced_", "promoted_")):
            assert "reader_fencing" not in evidence.observations
        if fault in ("promoted_unavailable", "promoted_fresh_stale"):
            assert controls[-1] == ("promoted", "resume")
            assert stages == ["promotion"]
        if fault.startswith("cold_"):
            assert stages == ["promotion", "restart"]
            assert pages[-3:] == ["primary", "standby", "cold-standby"]
            assert "reader_fencing" not in evidence.observations
    else:
        run()
        assert evidence.observations["replay"]["rewritten_rows"] == 1
        assert evidence.observations["acknowledgement"]["inserted"] == 2
        assert evidence.observations["restart"] == dict(
            durable_lsn=6,
            rows=4,
            indexed_rows=4,
            index_name=name,
            retired_body_absent=True,
        )
        assert stages == ["promotion", "restart", "retired"]
        assert pages == [
            "capture",
            "resume",
            "resume",
            "primary",
            "standby",
            "cold-standby",
        ]
        assert controls == [
            (phase, step)
            for phase in ("replay", "rewrap", "promoted", "cold")
            for step in ("capture", "resume")
        ]
        fresh_tail = [[k, records[k][0]] for k in sorted(records)[1:]]
        for step, phase in (
            ("reader_replay", "replay"),
            ("reader_rewrap", "rewrap"),
            ("reader_fencing", "promoted"),
        ):
            report = evidence.observations[step]
            assert report["page_sha256"] == canonical_json_sha256(cut)
            assert report["scope"] == f"hot_standby-{mode}/{step}"
            assert report["fresh_page_sha256"] == canonical_json_sha256(
                "native2:" + phase
            )
            assert report["fresh_tail_rows"] == len(fresh_tail) == 3
            assert report["fresh_tail_sha256"] == canonical_json_sha256(fresh_tail)
            if step != "reader_fencing":
                assert report["resumed_rows"] == 2
                assert report["expected_sha256"] == report["resumed_sha256"]
                assert report["resumed_sha256"] != report["fresh_tail_sha256"]
            else:
                assert report["former_status"] == 503
                assert report["promoted_status"] == 409
                assert report["cold_promoted_status"] == 409
                assert report["cold_fresh_page_sha256"] == canonical_json_sha256(
                    "native2:cold"
                )
                assert report["cold_fresh_tail_rows"] == len(fresh_tail)
                assert report["cold_fresh_tail_sha256"] == canonical_json_sha256(
                    fresh_tail
                )
            encoded = json.dumps(report)
            assert "native2:" not in encoded and old not in encoded
            assert all(
                k not in encoded and row["body"] not in encoded
                for k, (row, _) in records.items()
            )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "early_clear",
        "stale",
        "other_store",
        "other_standby",
        "other_inventory",
        "missing_seed",
        "stale_key",
        "lost_ref",
        "no_recovery",
        *(
            f"{copy}-{field}"
            for copy in ("activated", "retained")
            for field in (
                "generation",
                "topology_sha256",
                "checkpoint_sha256",
                "sha256",
                "format",
            )
        ),
    ],
)
def test_standby_retirement_tracks_the_replayed_primary_and_seed_copies(
    tmp_path, monkeypatch, fault
):
    import standby_qualification as standby
    from recovery.evidence import key_reference_index

    store = tmp_path / "primary"
    store.mkdir()
    envelope = store / "directory.key"
    envelope.write_bytes(b"working")
    manifest = tmp_path / "manifest"
    manifest.write_bytes(b"retained archive and live stores")
    key = standby._LIVE_PRIMARY
    original = dict(
        store_id="same-primary",
        sha256=standby.file_sha256(envelope).hex(),
        wrapping_key_id=key,
    )
    receipts = []

    def audit(command, **options):
        assert command[command.index("--retiring-key") + 1] == key
        assert command.count("--directory-envelope-root") == len(roots)
        assert ("--keyring-profiles" in command) is not blocked
        dependency = blocked and fault != "early_clear"
        rows = []
        for name, refs in expected.items():
            for ref in sorted(refs):
                if fault == "missing_seed" and ref == "activated":
                    continue
                stale = not blocked and fault == "stale_key" and ref == "wal"
                wrapping = key if stale else name
                member = envelope
                object_id = original["store_id"]
                if ref == "standby":
                    member = roots[1] / "directory.key"
                    object_id = "different" if fault == "other_standby" else "standby"
                if not blocked and fault == "other_store":
                    object_id = "replacement"
                rows.append(
                    dict(
                        ref=ref,
                        format="directory_key"
                        if ref in ("primary", "standby")
                        else "control",
                        object_id=object_id,
                        expected_sha256=standby.file_sha256(member).hex(),
                        wrapping_key_id=wrapping,
                        key_dependency=dict(key_reference=wrapping),
                        status="requires_key" if dependency else "verified_other_key",
                    )
                )
        return SimpleNamespace(
            returncode=int(dependency),
            stdout=json.dumps(
                dict(
                    status="retirement_dependency" if dependency else "verified_clear",
                    inventory_sha256="c" * 64
                    if fault == "other_inventory"
                    else standby.file_sha256(manifest).hex(),
                    copies=rows,
                )
            ),
        )

    verified = dict(
        generation="gen1",
        topology_sha256="2d" * 32,
        checkpoint_sha256="a5" * 32,
        metadata_sha256="36" * 32,
    )

    def replay(scripts, manifest, stores, report, target, **options):
        assert target == key and options["blocked"] is blocked
        assert options["envelope_pin"] == pin
        assert options["retained_roots"] == retained_roots
        assert stores == roots
        receipts.append(report["status"])
        resources = [
            dict(
                resource=dict(ref=item["ref"], format=item["format"]),
                components=[
                    dict(key_reference=item["wrapping_key_id"], key_version=None)
                ],
            )
            for item in report["copies"]
            if not (fault == "lost_ref" and item["ref"] == "retained")
        ]
        for item in resources:
            ref = item["resource"]["ref"]
            if ref in ("retained", "activated"):
                if fault != f"{ref}-format":
                    item["resource"]["format"] = "metadata_seed"
                item["sha256"] = (
                    "e0" * 32
                    if fault == f"{ref}-sha256"
                    else verified["metadata_sha256"]
                )
                item["standby_seed"] = {
                    name: "b7" * 32 if fault == f"{ref}-{name}" else verified[name]
                    for name in ("generation", "topology_sha256", "checkpoint_sha256")
                }
        scopes = [dict(id="directories", resources=resources)]
        return dict(scopes=scopes, key_index=key_reference_index(scopes))

    monkeypatch.setattr(standby, "subprocess", SimpleNamespace(run=audit))
    monkeypatch.setattr(standby, "qualify_directory_inventory", replay)
    for blocked in (True, False):
        roots = [store]
        retained_roots = None
        expected = {key: {"primary", "wal", "policy"}}
        if not blocked:
            activation = tmp_path / "standby"
            roots.append(
                activation
                / "live-generations/gen1/metadata/local-state/metadata-apply-store"
            )
            roots[1].mkdir(parents=True)
            (roots[1] / "directory.key").write_bytes(b"standby envelope")
            retained_roots = standby.standby_seed_roots(
                tmp_path / "archive", roots[1], "gen1"
            )
            assert retained_roots == {
                str(tmp_path / "archive"): dict(
                    kind="capture", refs=["standby/gen1/metadata"]
                ),
                str(activation): dict(
                    kind="activation", refs=["standby-activation/1/gen1/metadata"]
                ),
            }
            if fault != "stale":
                envelope.write_bytes(b"successor")
            expected = {
                "metadata": {"activated", "retained"},
                "metadata-primary": {"primary", "wal", "policy"},
                "metadata-standby": {"standby"},
            }

        pin = ("register", "b" * 64)

        def check():
            return standby._audit_live_key(
                "binary",
                roots,
                "ring",
                manifest,
                original,
                expected,
                envelope_pin=pin,
                profiles=None if blocked else "profiles",
                retained_roots=retained_roots,
                standby_scope=None if blocked else "standby",
                recovered=None if blocked or fault == "no_recovery" else verified,
            )

        if fault == "early_clear" or (fault and not blocked):
            with pytest.raises(AssertionError):
                check()
            return
        assert check() == (
            sum(map(len, expected.values())),
            "retirement_dependency" if blocked else "verified_clear",
        )
    assert receipts == ["retirement_dependency", "verified_clear"]


@pytest.mark.parametrize("changed", ["input", "receipt", None])
def test_standby_audit_freezes_the_independent_register(tmp_path, monkeypatch, changed):
    import retained_root

    root = tmp_path / "metadata"
    root.mkdir()
    key = root / "directory.key"
    key.write_bytes(b"stopped primary")
    register, digest = retained_root.standby_metadata_register(tmp_path, [root])
    inventory = tmp_path / "inventory.json"
    inventory.write_text("{}")
    checked = []

    def replay(scripts, base, scope, report, *, blocked):
        assert blocked
        copied = base / scope["replica_envelopes"]
        assert copied != register and copied.read_bytes() == register.read_bytes()
        assert scope["replica_envelopes_sha256"] == digest
        assert json.loads(copied.read_bytes())["envelopes"] == {
            str(key): dict(
                owner="antfly/standalone/metadata/v1",
                use="retained",
                sha256=hashlib.sha256(key.read_bytes()).hexdigest(),
            )
        }
        checked.append(True)
        return {
            "scopes": [
                {
                    "replica_envelopes_sha256": "a" * 64
                    if changed == "receipt"
                    else digest
                }
            ]
        }

    monkeypatch.setattr(retained_root, "_replay_inventory_plan", replay)
    if changed == "input":
        register.write_bytes(b"{}")

    def run():
        return retained_root.qualify_directory_inventory(
            tmp_path,
            inventory,
            [root],
            {},
            "primary",
            blocked=True,
            envelope_pin=(register, digest),
        )

    if changed:
        with pytest.raises(AssertionError):
            run()
    else:
        assert run()["scopes"][0]["replica_envelopes_sha256"] == digest
    assert checked == ([] if changed == "input" else [True])
