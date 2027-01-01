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

"""Exercise retirement against real audit plans and cold recovery reports."""

import hashlib
import json
import os
import secrets
import signal
import subprocess
import time
from datetime import timedelta
from types import SimpleNamespace

import pytest

import encryption_operation
import test_verify_key_retirement_evidence as fixtures
import verify_key_retirement_evidence as verifier
from recovery import operation_control
from recovery import retirement as audit
from recovery import operation_retirement as retirement_lifecycle, operations
from recovery.evidence import canonical_json_sha256 as digest, RecoveryDeadlineExceeded
from recovery.replica_roster import PLACEMENT_FORMAT
from test_operation_managed import LostReply, advance_to
from test_operations import after_receipt_sync

retirement = fixtures.retirement
inventories = fixtures.inventories
voter_plan = fixtures.voter_plan
rolling_plan = fixtures.rolling_plan
standby_files = fixtures.standby_files
standby_cli = fixtures.standby_cli


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def publish(scope, path):
    scope["require_audit_pins"] = True
    for entry in scope["scopes"]:
        entry["report_sha256"] = sha(path.parent / entry["report"])
    path.write_text(json.dumps(scope))


def case(backend, path, scope, now, *, observe=False, **approval):
    state = path.parent / "lifecycle"
    state.mkdir(mode=0o700)
    plan = dict(
        version=1,
        operation="reconcile" if observe else "retire",
        operation_id=secrets.token_hex(16),
        backend=backend,
        limits=dict(max_rows=1, max_bytes=1 << 20, memory_bytes=8 << 20, concurrency=1),
        spec=dict(
            plan=str(path),
            plan_sha256=sha(path),
            scopes=sorted(row["id"] for row in scope["scopes"]),
            keys=sorted(scope["fleet_retiring_keys"]),
            archive_ciphers=[],
            **approval,
        ),
    )
    checkpoint = state / (plan["operation_id"] + ".json")
    h = SimpleNamespace(
        plan=plan,
        slot=checkpoint,
        now=now,
        file=path,
        scope=scope,
        secret=secrets.token_bytes(32),
    )

    def turn(action="advance", **options):
        factory = (
            retirement_lifecycle.InventoryAdapter
            if observe
            else retirement_lifecycle.RetirementAdapter
        )
        adapter = factory(h.plan, clock=lambda: h.now)
        return operations.run(
            h.plan,
            h.slot,
            operator_secret=h.secret,
            adapter=adapter,
            action=action,
            **options,
        )

    def repin():
        publish(scope, path)
        plan["spec"]["plan_sha256"] = sha(path)

    h.repin = repin
    h.turn = turn
    return h


@pytest.fixture(params=["raft", "quepaxa"])
def voters(request, voter_plan, rolling_plan, tmp_path):
    backend = request.param
    scope, reports, document, _ = rolling_plan
    pin = scope["voter_recovery"]["rolling"]["cluster-1"]
    pin["groups"] = {"17": pin["groups"]["group-1"]}
    pin["membership_format"] = PLACEMENT_FORMAT
    pin["placement"] = dict(
        backend=backend,
        generations={"17": {node: i for i, node in enumerate(pin["order"])}},
    )
    membership = digest(
        [PLACEMENT_FORMAT, "cluster-1", pin["groups"], pin["placement"]]
    )
    pin["membership_sha256"] = document["final"]["cluster-1"]["membership_sha256"] = (
        membership
    )
    for voter in document["voters"]:
        voter["restart"]["membership_sha256"] = membership
    fixtures._add_placement_reports(pin, document)
    fixtures._bind_live_owners(
        voter_plan,
        {
            f"live-{v}": (
                f"antfly/data-raft/wal/v1/{int(v):032x}/17/{v}"
                if backend == "raft"
                else f"quepaxa-wal/{'61' * 32}/7/17/1/{v}"
            )
            for v in pin["order"]
        },
    )
    entry = next(row for row in scope["scopes"] if row["id"] == "local")
    entry["key_dependency_version"] = 1
    entry["retained_roots"] = {
        str(tmp_path / "directory.key"): {
            "kind": "directory_key",
            "refs": ["generation"],
        }
    }
    inventory = json.loads((tmp_path / entry["inventory"]).read_bytes())
    local = reports["local"]
    audits = {row["ref"]: row for row in local["copies"]}
    for item in list(inventory["copies"]):
        row = audits[item["ref"]]
        fixtures._handoff_directory(item, row)
        if item["ref"].startswith("live-"):
            fixtures._handoff_wal_controls(tmp_path, item, row, inventory, local)
    coverage = local["directory_envelope_coverage"][0]
    coverage["replica_wal_refs"] = sorted(
        row["ref"]
        for row in local["copies"]
        if row["format"] == "directory_manifest_artifact"
    )
    coverage["secondary_index_sha256"] = audit.secondary_commitment(
        tmp_path / "replica",
        tmp_path,
        inventory["copies"],
        {r["ref"]: r for r in local["copies"]},
    )
    (tmp_path / entry["inventory"]).write_text(json.dumps(inventory))
    fixtures._bind_live_owners(voter_plan, {})
    path = voter_plan[4](document)
    publish(scope, path)
    h = case(backend, path, scope, voter_plan[5], clusters=["cluster-1"])
    h.recovery = tmp_path / scope["voter_recovery"]["path"]
    h.report = tmp_path / entry["report"]
    h.inventory = tmp_path / entry["inventory"]
    h.document = document
    return h


@pytest.fixture
def standby(inventories, standby_files, standby_cli, tmp_path):
    plan, reports, write, now = inventories
    _, pin, checkpoint, archive = standby_files
    executable, cli = standby_cli
    scope, report = fixtures._standby_seed_scope(
        inventories, tmp_path, "standby", "metadata_seed"
    )
    scope["key_dependency_version"] = 1
    plan.update(
        scopes=[scope],
        fleet_retiring_keys=scope["retiring_keys"],
        standby_recovery=pin(executable),
    )
    reports["standby"] = report
    path = write()
    publish(plan, path)
    pair = dict(
        generation="ha-1",
        topology_sha256="8f" * 32,
        checkpoint_sha256=sha(checkpoint),
        archive_sha256=sha(archive),
        seeds=[
            dict(
                scope_id="standby", ref="seed", format="metadata_seed", sha256="71" * 32
            )
        ],
    )
    h = case(
        "hot_standby",
        path,
        plan,
        now,
        antfly=str(executable),
        standby_bindings={"seed-a": pair},
    )
    h.pair = pair
    h.executable, h.cli = executable, cli
    h.archive, h.checkpoint = archive, checkpoint
    h.report = tmp_path / scope["report"]
    h.inventory = tmp_path / scope["inventory"]
    return h


def inventory_case(inventories, blocked):
    scope, reports, write, now = inventories
    # A read-only mixed-provider inventory has no voter or promotion authority.
    scope["scopes"] = [item for item in scope["scopes"] if item["id"] in ("gcs", "ebs")]
    scope["fleet_retiring_keys"] = sorted(
        {key for item in scope["scopes"] for key in item["retiring_keys"]}
    )
    if blocked:
        report = reports["gcs"]
        target = report["retiring_keys"][0]
        report["copies"][0].update(kms_key_name=target, required_retiring_keys=[target])
        report["status"] = audit.DEPENDENCY
    path = write()
    publish(scope, path)
    return case("local", path, scope, now, observe=True)


@pytest.mark.parametrize("blocked", [False, True])
def test_reconcile_observes_but_never_authorizes_retirement(inventories, blocked):
    h = inventory_case(inventories, blocked)
    for _ in range(14):
        result = h.turn()
        assert "required_approval" not in result
        if result["finished"]:
            break
    assert result["phase"] == "complete"
    proof = result["evidence"]["verify"]
    assert proof["dependencies"] == int(blocked)
    assert proof["blocked_scope_indices"] == ([1] if blocked else [])
    assert proof["recovery_members"] == 0
    assert result["evidence"]["publish"]["inventory_only"]
    assert result["evidence"]["retire"]["status"] == "inventory_only"
    assert not result["evidence"]["retire"]["deletion_authorized"]
    assert audit.CLEAR not in json.dumps(result)
    assert h.turn(action="status") == result
    replace(h.file)
    with pytest.raises(ValueError):
        h.turn(action="status")


def test_reconcile_cannot_bind_a_replicated_receipt(inventories):
    h = inventory_case(inventories, True)
    h.turn()
    h.plan["backend"] = "quepaxa"
    with pytest.raises(ValueError):
        h.turn()
    h.plan["backend"] = "local"
    h.plan["operation"] = "retire"
    with pytest.raises(ValueError):
        h.turn()


def test_rolling_clear(voters):
    h = voters
    result = audit.reconcile(h.file, lambda: h.now, dependency_manifest=True)
    assert result["status"] == audit.CLEAR, (
        [row.get("reason") for row in result["scopes"]],
        result["fleet"]["voter_recovery"].get("reason"),
    )
    final = advance_to(h.turn, "retire")
    assert final["evidence"]["verify"]["recovery_members"] == 3
    approved = h.turn(approval=final["required_approval"])
    assert approved["phase"] == "complete"


def test_standby_clear(standby):
    h = standby
    result = audit.reconcile(
        h.file, lambda: h.now, antfly=h.executable, dependency_manifest=True
    )
    assert result["status"] == audit.CLEAR, result
    final = advance_to(h.turn, "retire")
    assert final["evidence"]["verify"]["recovery_members"] == 1
    assert final["evidence"]["verify"]["standby_bindings_sha256"] == digest(
        h.plan["spec"]["standby_bindings"]
    )
    approved = h.turn(approval=final["required_approval"])
    assert approved["phase"] == "complete"


def replace(path):
    other = path.with_name(path.name + ".replaced")
    other.write_bytes(path.read_bytes())
    other.chmod(path.stat().st_mode & 0o777)
    os.replace(other, path)


@pytest.mark.parametrize("target", ["report", "inventory", "file", "recovery"])
def test_replacement_even_with_same_bytes_blocks_approved_turn(voters, target):
    h = voters
    final = advance_to(h.turn, "retire")
    replace(getattr(h, target))
    with pytest.raises(operations.OperationFailed) as rejected:
        h.turn(approval=final["required_approval"])
    assert rejected.value.report["error"] == "rejected"
    assert "retire" not in rejected.value.report["evidence"]


def test_approval_pins_receipt_and_retry_recovers_one_cut(voters, monkeypatch):
    h = voters
    report = advance_to(h.turn, "retire")
    assert report["progress"]["files"] == report["progress"]["batches"] == 5
    approved = report["required_approval"]
    for bad in [None, "f1" * 32]:
        with pytest.raises(ValueError, match="approval"):
            h.turn(approval=bad)
    with pytest.raises(ValueError, match="authorized"):
        h.turn("cancel")
    save = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("phase") == "complete":
            raise LostReply()
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(LostReply):
            h.turn(approval=approved)
    assert h.turn("status")["required_approval"] == approved
    done = h.turn(approval=approved)
    assert done == h.turn("status") == h.turn()
    assert not done["evidence"]["retire"]["keys_destroyed"]
    assert not done["evidence"]["retire"]["deletion_authorized"]
    assert str(h.file) not in json.dumps(done)
    assert str(h.file).encode() not in h.slot.read_bytes()
    assert h.file.exists() and h.recovery.exists() and h.inventory.exists()


def cli_inputs(h):
    root = h.file.parent
    config = root / "op.json"
    config.write_text(json.dumps(h.plan))
    secret = root / "credential"
    secret.write_bytes(h.secret)
    secret.chmod(0o600)
    return [
        "--plan",
        str(config),
        "--state-dir",
        str(h.slot.parent),
        "--controller-secret-file",
        str(secret),
    ]


def cli_approval(h):
    args = cli_inputs(h)
    preview = encryption_operation.run(["plan", *args])
    assert preview["plan"]["estimated"]["scopes"] == len(h.scope["scopes"])
    proposed = encryption_operation.run(
        [
            "advance",
            *args,
            "--max-turns",
            "24",
            "--if-match",
            preview["checkpoint_sha256"],
        ]
    )
    assert proposed["phase"] == "retire"
    final = encryption_operation.run(
        ["advance", *args, "--retirement-approval", proposed["required_approval"]]
    )
    assert (
        final["phase"] == "complete"
        and final["evidence"]["retire"]["status"] == audit.CLEAR
    )
    assert encryption_operation.run(["status", *args]) == final
    replace(h.report)
    with pytest.raises(ValueError, match="replaced"):
        encryption_operation.run(["status", *args])


def test_rolling_cli(voters):
    cli_approval(voters)


def test_standby_cli(standby):
    cli_approval(standby)


def _roster_size(h, *, antfly=None):
    raw = h.file.read_bytes()
    entries, *_, recoveries = audit.read_plan(raw, h.file.parent)
    roster = audit.EvidenceRoster(entries, recoveries, None, antfly=antfly)
    return len(raw) + sum(path.stat().st_size for path in roster.files)


def test_rolling_checkpoint_and_retirement_use_the_same_byte_limit(voters, capsys):
    h = voters
    size = _roster_size(h)
    output = h.file.parent / "progress.json"
    progress = ["--rotation-progress", "--checkpoint-out", str(output)]

    def verify(limit, flags, expected):
        rc = verifier.main(["--max-bytes", str(limit), *flags, str(h.file)])
        report = json.loads(capsys.readouterr().out)
        assert (rc, report["status"]) == expected
        assert operation_control.current() is None
        if rc == 2:
            assert "byte budget" in report["reason"]

    verify(size - 1, progress, (2, audit.UNVERIFIED))
    assert not output.exists()
    verify(size, progress, (3, audit.PROGRESS))
    resume = ["--resume-from", str(output)]
    verify(size, resume, (2, audit.UNVERIFIED))
    verify(size + output.stat().st_size, resume, (0, audit.CLEAR))
    h.plan["limits"]["max_bytes"] = size - 1
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn()
    assert failed.value.report["error"] == "rejected"
    assert failed.value.report["phase"] == "validate"


@pytest.mark.parametrize("boundary", ["file", "directory"])
def test_stopped_rotation_checkpoint_retries_only_a_verified_cut(
    voters, capsys, monkeypatch, boundary
):
    h = voters
    output = h.file.parent / "checkpoint.json"
    args = ["--rotation-progress", "--checkpoint-out", str(output), str(h.file)]
    original = signal.getsignal(signal.SIGTERM)
    sync = os.fsync
    calls = 0

    def stop(fd):
        nonlocal calls
        calls += 1
        sync(fd)
        if calls == (1 if boundary == "file" else 2):
            handler = signal.getsignal(signal.SIGTERM)
            assert callable(handler) and handler is not original
            handler(signal.SIGTERM, None)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", stop)
        assert verifier.main(args) == 2
    assert signal.getsignal(signal.SIGTERM) is original
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == audit.UNVERIFIED
    assert "interrupted" in result["reason"]
    assert output.exists() == (boundary == "directory")
    assert not list(output.parent.glob(".rotation-*"))
    assert verifier.main(["--retry-checkpoint", *args]) == 3
    assert json.loads(capsys.readouterr().out) == json.loads(output.read_bytes())


def test_direct_retirement_rejects_excess_budget_and_expired_turn(voters, capsys):
    h = voters
    with operation_control.admitted(time.monotonic() + 30, h.plan["limits"]):
        assert verifier.main(["--timeout-seconds", "60", str(h.file)]) == 2
        assert "exceeds parent" in json.loads(capsys.readouterr().out)["reason"]
        assert verifier.main(["--timeout-seconds", "1e-50", str(h.file)]) == 2
        assert "deadline" in json.loads(capsys.readouterr().out)["reason"]
        assert verifier.main([str(h.file)]) == 0
        assert json.loads(capsys.readouterr().out)["status"] == audit.CLEAR


@pytest.mark.parametrize("action", ["status", "advance", "plan"])
def test_completion_is_historical_after_expiry_or_generation_change(voters, action):
    h = voters
    approved = advance_to(h.turn, "retire")["required_approval"]
    done = h.turn(approval=approved)
    receipt = done["evidence"]["retire"]
    assert receipt["valid_until"] == h.scope["valid_until"]
    original = h.now
    h.now = audit.timestamp(receipt["valid_until"])
    with pytest.raises(ValueError, match="expired"):
        h.turn(action)
    h.now = original - timedelta(seconds=1)
    with pytest.raises(ValueError, match="rollback"):
        h.turn(action)
    h.now = original + timedelta(seconds=1)
    assert h.turn(action) == done
    replace(h.inventory)
    with pytest.raises(ValueError, match="replaced"):
        h.turn(action)


def test_retirement_rechecks_evidence_expiry_after_receipt_sync(voters, monkeypatch):
    h = voters
    approved = advance_to(h.turn, "retire")["required_approval"]
    expires = audit.timestamp(h.scope["valid_until"])
    after_receipt_sync(monkeypatch, "complete", lambda: setattr(h, "now", expires))
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn(approval=approved)
    report = failed.value.report
    assert report == h.turn("status") and report["claimed"]
    assert report["phase"] == "retire" and "retire" not in report["evidence"]
    assert report["required_approval"] == approved
    assert "expired" in str(failed.value.__cause__)


@pytest.fixture
def approved_archive(voters):
    root = voters.file.parent / "archive"
    root.mkdir()
    local = next(entry for entry in voters.scope["scopes"] if entry["id"] == "local")
    local["retained_roots"][str(root)] = dict(kind="archives", refs=[])
    voters.repin()
    return voters, root


@pytest.mark.parametrize(
    "phase, next_phase",
    [("verify", "publish"), ("publish", "retire"), ("retire", "complete")],
)
def test_publication_keeps_independent_archive_walk_through_sync(
    approved_archive, monkeypatch, phase, next_phase
):
    h, root = approved_archive
    preview = advance_to(h.turn, phase)
    approval = preview.get("required_approval")
    member = root / "forgotten.afe"
    after_receipt_sync(monkeypatch, next_phase, lambda: member.write_bytes(b"new"))
    with pytest.raises(operations.OperationFailed) as rejected:
        h.turn(approval=approval)
    assert member.exists()
    report = rejected.value.report
    assert report["phase"] == phase and report["claimed"]
    assert phase not in report["evidence"]
    assert "retirement evidence changed" in str(rejected.value.__cause__)
    with pytest.raises(operations.OperationFailed):
        h.turn(approval=approval)


def test_completed_receipt_rechecks_mount_after_directory_sync(
    approved_archive, monkeypatch
):
    h, root = approved_archive
    approval = advance_to(h.turn, "retire")["required_approval"]
    persist = operations.publish_checkpoint_bytes

    def save(directory, path, expected, **options):
        generation = persist(directory, path, expected, **options)
        if json.loads(expected)["state"]["phase"] == "complete":
            (root / "new.afe").write_bytes(b"new")
        return generation

    monkeypatch.setattr(operations, "publish_checkpoint_bytes", save)
    with pytest.raises(ValueError, match="retirement evidence changed"):
        h.turn(approval=approval)
    assert json.loads(h.slot.read_bytes())["state"]["phase"] == "complete"
    with pytest.raises(ValueError, match="retirement blocked"):
        h.turn("status")


def test_retirement_checks_declared_roots_after_receipt_encoding(
    approved_archive, monkeypatch, capsys
):
    h, root = approved_archive
    encode = operation_control.encode_report

    def add_member(*args, **kwargs):
        result = encode(*args, **kwargs)
        (root / "new.afe").write_bytes(b"new")
        return result

    monkeypatch.setattr(operation_control, "encode_report", add_member)
    assert verifier.main([str(h.file)]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == audit.UNVERIFIED
    assert "retirement evidence changed" in result["reason"]


@pytest.mark.parametrize("action", ["advance", "status"])
def test_operation_cli_rechecks_archive_after_receipt_encoding(
    approved_archive, monkeypatch, capsys, action
):
    h, root = approved_archive
    args = cli_inputs(h)
    approval = advance_to(h.turn, "retire")["required_approval"]
    if action == "status":
        assert h.turn(approval=approval)["finished"]
    else:
        args = [*args, "--retirement-approval", approval]
    encode = operation_control.encode_report
    member = root / "new.afe"

    def add_member(report):
        assert report["phase"] == "complete"
        encoded = encode(report)
        member.write_bytes(b"new")
        return encoded

    with monkeypatch.context() as patch:
        patch.setattr(operation_control, "encode_report", add_member)
        assert encryption_operation.main([action, *args]) == 1
    assert json.loads(capsys.readouterr().out) == dict(
        version=1, error="rejected", finished=False
    )
    # The final receipt is already durable. An unacknowledged publication
    # may be read again only once the original inventory reconciles.
    saved = h.slot.read_bytes()
    assert json.loads(saved)["state"]["phase"] == "complete"
    assert encryption_operation.main(["status", *args]) == 1
    assert not json.loads(capsys.readouterr().out)["finished"]
    member.unlink()
    assert encryption_operation.main([action, *args]) == 0
    assert json.loads(capsys.readouterr().out)["finished"]
    assert h.slot.read_bytes() == saved


def test_expiry_after_proposal_requires_new_plan(voters):
    h = voters
    approval = advance_to(h.turn, "retire")["required_approval"]
    h.now = audit.timestamp(h.scope["valid_until"]) + timedelta(seconds=1)
    with pytest.raises(operations.OperationFailed) as rejected:
        h.turn(approval=approval)
    assert (
        rejected.value.report["phase"] == "retire"
        and not rejected.value.report["finished"]
    )


def test_inventory_cli_keeps_original_lease_through_final_encoding(
    inventories, monkeypatch, capsys
):
    h = inventory_case(inventories, True)
    args = cli_inputs(h)
    adapter = retirement_lifecycle.InventoryAdapter
    monkeypatch.setattr(
        retirement_lifecycle,
        "InventoryAdapter",
        lambda plan: adapter(plan, clock=lambda: h.now),
    )
    encode = operation_control.encode_report

    def expire(report):
        # Intermediate turns must not serialize or refresh an observation.
        assert report["phase"] == "complete"
        encoded = encode(report)
        h.now = audit.timestamp(report["evidence"]["verify"]["valid_until"])
        return encoded

    monkeypatch.setattr(operation_control, "encode_report", expire)
    assert encryption_operation.main(["advance", *args, "--max-turns", "24"]) == 1
    assert json.loads(capsys.readouterr().out) == dict(
        version=1, error="rejected", finished=False
    )
    assert json.loads(h.slot.read_bytes())["state"]["phase"] == "complete"


def test_signed_progress_pause_resume_cancel_after_inventory_withdrawal(voters):
    h = voters
    advance_to(h.turn, "execute")
    first = h.turn()
    assert first["progress"]["files"] == 1 and first["phase"] == "execute"
    assert h.turn("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        h.turn()
    h.turn("resume")
    assert h.turn()["progress"]["files"] == 2
    h.report.unlink()
    h.now += timedelta(days=1)
    cancelled = h.turn("cancel")
    assert (
        cancelled["phase"] == "cancelled"
        and not cancelled["evidence"]["cancel"]["keys_destroyed"]
    )
    assert h.turn("cancel") == cancelled


@pytest.mark.parametrize(
    "field",
    [
        "backend",
        "membership",
        "roster",
        "keys",
        "scopes",
        "cipher",
        "audit",
        "descriptors",
        "digest",
        "size",
    ],
)
def test_scope_and_backend_must_be_independently_pinned(voters, field):
    h = voters
    backend = h.plan["backend"]
    spec = h.plan["spec"]
    recovery = h.scope["voter_recovery"]
    opposite = "raft" if backend == "quepaxa" else "quepaxa"
    if field == "backend":
        h.plan["backend"] = opposite
    elif field == "membership":
        pin = recovery["rolling"]["cluster-1"]
        pin["membership_transitions"] = [dict(placement=dict(backend=opposite))]
        h.repin()
    elif field == "roster":
        spec["clusters"].append("hidden")
    elif field == "keys":
        spec["keys"].append("wrong")
    elif field == "scopes":
        spec["scopes"].remove("gcs")
    elif field == "cipher":
        spec["archive_ciphers"] = ["aes256-gcm"]
    elif field == "audit":
        del h.scope["require_audit_pins"]
        for scope in h.scope["scopes"]:
            del scope["report_sha256"]
        h.file.write_text(json.dumps(h.scope))
        spec["plan_sha256"] = sha(h.file)
    elif field == "descriptors":
        del next(row for row in h.scope["scopes"] if row["id"] == "local")[
            "key_dependency_version"
        ]
        h.repin()
    elif field == "digest":
        spec["plan_sha256"] = "12" * 32
    else:
        h.plan["limits"]["max_bytes"] = h.file.stat().st_size + 1
    with pytest.raises((ValueError, operations.OperationFailed)):
        h.turn()


@pytest.mark.parametrize(
    "fault", ["quorum", "roster", "final", "retained", "detached", "oldkey", "keyring"]
)
def test_real_audit_failure_prevents_publication(voters, fault):
    h = voters
    first = h.document["voters"][0]
    rolling = h.scope["voter_recovery"]
    if fault == "oldkey":
        local = json.loads(h.report.read_bytes())
        row = next(copy for copy in local["copies"] if copy["ref"] == "generation")
        row["wrapping_key_id"] = row["key_dependency"]["key_reference"] = "old"
        row["status"] = "requires_key"
        local["status"] = audit.DEPENDENCY
        h.report.write_text(json.dumps(local))
    elif fault == "retained":
        del rolling["retained_directories"]
    elif fault == "detached":
        local = next(entry for entry in h.scope["scopes"] if entry["id"] == "local")
        del local["retained_roots"]
    elif fault == "keyring":
        rolling["rolling"]["cluster-1"]["keyrings"]["1"].append("old")
    elif fault == "quorum":
        first["restart"]["ready_during"] = []
    elif fault == "roster":
        h.document["voters"].pop()
    else:
        h.document["final"]["cluster-1"]["local_reads"].pop()
    h.recovery.write_text(json.dumps(h.document))
    rolling["sha256"] = sha(h.recovery)
    h.repin()
    result = audit.reconcile(h.file, lambda: h.now, dependency_manifest=True)
    assert result["status"] == (
        audit.DEPENDENCY if fault == "oldkey" else audit.UNVERIFIED
    )
    advance_to(h.turn, "verify")
    with pytest.raises(operations.OperationFailed) as rejected:
        h.turn()
    assert rejected.value.report["phase"] == "verify"
    assert (
        not rejected.value.report["evidence"]
        and "required_approval" not in rejected.value.report
    )


def test_deferred_publication_rechecks_frozen_source_under_mutation(
    voters, monkeypatch
):
    h = voters
    advance_to(h.turn, "publish")
    fixtures.change_during_first_scope(monkeypatch, lambda: replace(h.report))
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn()
    assert failed.value.report["phase"] == "publish"
    assert "publish" not in failed.value.report["evidence"]


@pytest.mark.parametrize("target", ["archive", "checkpoint", "executable"])
def test_standby_reconciliation_pins_every_pair_and_binary(standby, target):
    h = standby
    proposal = advance_to(h.turn, "retire")
    replace(getattr(h, target))
    with pytest.raises(operations.OperationFailed):
        h.turn(approval=proposal["required_approval"])


def test_standby_verifier_must_pass_again_on_approval_and_status(standby):
    h = standby
    proposal = advance_to(h.turn, "retire")
    h.cli["restored_rows"] = 1
    with pytest.raises(operations.OperationFailed):
        h.turn(approval=proposal["required_approval"])
    h.cli["restored_rows"] = 0
    assert h.turn(approval=proposal["required_approval"])["phase"] == "complete"
    h.cli["pq_verifiers"] = 0
    with pytest.raises(ValueError):
        h.turn("status")


def test_standby_deadline_bounds_each_native_dispatch(standby, monkeypatch):
    h = standby
    called = []
    real = subprocess.run

    def inspect(args, **options):
        called.append(options["timeout"])
        return real(args, **options)

    monkeypatch.setattr(subprocess, "run", inspect)
    with pytest.raises(RecoveryDeadlineExceeded):
        audit.reconcile(
            h.file, lambda: h.now, antfly=h.executable, deadline=time.monotonic() - 1
        )
    assert not called
    advance_to(h.turn, "verify")
    assert h.turn(deadline=time.monotonic() + 2)["phase"] == "publish"
    assert len(called) == 1 and 0 < called[0] <= 2


@pytest.mark.parametrize(
    "change", ["generation", "topology_sha256", "seed", "format", "ref", "missing"]
)
def test_standby_requires_the_approved_generation_and_each_ciphertext(standby, change):
    h = standby
    seed = h.pair["seeds"][0]
    if change == "generation":
        h.pair[change] = "ha-2"
    elif change == "topology_sha256":
        h.pair[change] = "b4" * 32
    elif change == "seed":
        seed["sha256"] = "81" * 32
    elif change == "format":
        seed["format"] = "auth_seed"
    elif change == "ref":
        seed["ref"] = "other"
    else:
        h.pair["seeds"].append(dict(seed, ref="missing"))
    with pytest.raises(operations.OperationFailed) as failed:
        advance_to(h.turn, "retire")
    assert failed.value.report["phase"] == "verify"


@pytest.mark.parametrize("field", ["checkpoint_sha256", "archive_sha256"])
def test_standby_ref_cannot_substitute_a_different_verified_pair(standby, field):
    h = standby
    # The independent checkpoint verifier still accepts the actual pair.
    # This operation was approved against different recovery files.
    h.pair[field] = "c5" * 32
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn()
    assert failed.value.report["phase"] == "validate"


@pytest.mark.parametrize(
    "fault",
    ["duplicate", "unapproved-scope", "empty", "no-topology", "no-pair", "conflicting"],
)
def test_standby_approval_requires_unambiguous_capture_bindings(standby, fault):
    h = standby
    spec = h.plan["spec"]
    seed = h.pair["seeds"][0]
    if fault == "duplicate":
        h.pair["seeds"].append(dict(seed))
    elif fault == "unapproved-scope":
        seed["scope_id"] = "not-enrolled"
    elif fault == "empty":
        h.pair["seeds"] = []
    elif fault == "no-topology":
        del h.pair["topology_sha256"]
    elif fault == "no-pair":
        spec["standby_refs"] = sorted(spec.pop("standby_bindings"))
    else:
        spec["standby_bindings"]["mirror"] = dict(h.pair, archive_sha256="af" * 32)
    with pytest.raises(ValueError):
        h.turn()
    assert not h.slot.exists()


@pytest.mark.parametrize("cover_activation", [True, False])
def test_standby_capture_and_activation_share_a_verifier_but_require_both_copies(
    standby, tmp_path, cover_activation
):
    h = standby
    inventory = json.loads(h.inventory.read_bytes())
    report = json.loads(h.report.read_bytes())
    entry = h.scope["scopes"][0]
    # Capture and installation have different directory layouts. Both retain
    # the same authenticated topology and seed bytes until reclamation.
    entry["retained_roots"].clear()
    inventory["standby_roots"].clear()
    for kind in ("capture", "activation"):
        root = tmp_path.resolve() / kind
        ref = "seed" if kind == "capture" else "installed"
        content = root / "generations" / "ha-1"
        if kind == "capture":
            content = content / "content"
        else:
            inventory["copies"].append(dict(inventory["copies"][0], ref=ref))
            report["copies"].append(dict(report["copies"][0], ref=ref))
            if cover_activation:
                h.pair["seeds"].append(dict(h.pair["seeds"][0], ref=ref))
        inventory["copies"][-1]["path"] = str(content / "standalone-metadata.afe")
        inventory["standby_roots"][str(root)] = dict(kind=kind, seed_count=1)
        entry["retained_roots"][str(root)] = dict(kind=kind, refs=[ref])
    h.inventory.write_text(json.dumps(inventory))
    report["inventory_sha256"] = entry["inventory_sha256"] = sha(h.inventory)
    h.report.write_text(json.dumps(report))
    h.repin()
    # The two inventories must be valid independent of the operator's mapping.
    result = audit.reconcile(
        h.file, lambda: h.now, antfly=h.executable, dependency_manifest=True
    )
    assert result["status"] == audit.CLEAR, result
    advance_to(h.turn, "verify")
    if not cover_activation:
        with pytest.raises(operations.OperationFailed):
            h.turn()
        return
    proof = advance_to(h.turn, "retire")["evidence"]["verify"]
    assert (proof["resources"], proof["recovery_members"]) == (2, 1)


@pytest.mark.parametrize("action", ["approval", "status"])
def test_standby_binding_rechecked_even_after_verified_publication(
    standby, monkeypatch, action
):
    h = standby
    proposal = advance_to(h.turn, "retire")
    if action == "status":
        h.turn(approval=proposal["required_approval"])
    reconcile = audit.reconcile

    def changed(*args, **kwargs):
        result = reconcile(*args, **kwargs)
        row = result["dependency_manifest"]["scopes"][0]["resources"][0]
        row["standby_seed"]["generation"] = "ha-2"
        return result

    monkeypatch.setattr(audit, "reconcile", changed)
    if action == "status":
        with pytest.raises(ValueError, match="uncovered retained standby seed"):
            h.turn("status")
    else:
        with pytest.raises(operations.OperationFailed):
            h.turn(approval=proposal["required_approval"])


def test_standby_seed_must_reproduce_the_verifier_checkpoint(standby):
    h = standby
    # Each verifier passes on its own, but the authenticated metadata rows
    # did not reproduce the checkpoint covered by the archived public keys.
    report = json.loads(h.report.read_bytes())
    report["copies"][0]["checkpoint_sha256"] = "d2" * 32
    h.report.write_text(json.dumps(report))
    h.repin()
    result = audit.reconcile(
        h.file, lambda: h.now, antfly=h.executable, dependency_manifest=True
    )
    assert result["status"] == audit.CLEAR
    advance_to(h.turn, "verify")
    with pytest.raises(operations.OperationFailed):
        h.turn()


def test_standby_requires_expected_refs(standby):
    h = standby
    h.plan["spec"]["standby_bindings"] = {"other": h.pair}
    with pytest.raises(operations.OperationFailed):
        h.turn()


def test_large_standby_body_streams_under_control_document_budget(standby, capsys):
    h = standby
    h.plan["limits"].update(max_bytes=4 << 20, memory_bytes=4 << 20)
    h.archive.write_bytes(b"A" * (1 << 20))
    pin = h.scope["standby_recovery"]
    controls = h.file.parent / pin["path"]
    document = json.loads(controls.read_bytes())
    document["copies"][0]["archive_sha256"] = h.pair["archive_sha256"] = sha(h.archive)
    controls.write_text(json.dumps(document))
    pin["sha256"] = sha(controls)
    h.repin()
    size = _roster_size(h, antfly=h.executable)
    args = ["--antfly", str(h.executable), "--memory-bytes", str(4 << 20), str(h.file)]
    assert verifier.main(["--max-bytes", str(size - 1), *args]) == 2
    assert "byte budget" in json.loads(capsys.readouterr().out)["reason"]
    assert verifier.main(["--max-bytes", str(size), *args]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == audit.CLEAR

    stage = advance_to(h.turn, "retire")
    assert stage["progress"]["bytes"] > 1 << 20
    assert h.turn(approval=stage["required_approval"])["phase"] == "complete"


def test_oversized_control_document_rejected_early(voters):
    h = voters
    h.report.write_bytes(h.report.read_bytes() + b" " * (1 << 20))
    h.plan["limits"]["max_bytes"] = 4 << 20
    h.repin()
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn()
    assert failed.value.report["phase"] == "validate"


def test_retirement_pin_recheck_stops_between_batches(voters, monkeypatch):
    h = voters
    stopped = False
    batches = []
    original = retirement_lifecycle.current_generations

    def observed(pins):
        nonlocal stopped
        batches.append(len(pins))
        stopped = True
        return original(pins)

    def revoked():
        if stopped:
            raise InterruptedError("operation withdrawn")

    with monkeypatch.context() as patch:
        patch.setattr(retirement_lifecycle, "current_generations", observed)
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn(check_current=revoked)
    assert failed.value.report["error"] == "interrupted"
    assert failed.value.report["phase"] == "validate"
    assert batches == [h.plan["limits"]["max_rows"]]
    assert h.turn()["phase"] == "prepare"


def test_retry_mid_scan_does_not_skip_interrupted_document(voters, monkeypatch):
    h = voters
    advance_to(h.turn, "execute")
    first = h.turn()

    def stop(*args, **kwargs):
        raise InterruptedError("sensitive operator diagnosis")

    with monkeypatch.context() as patch:
        patch.setattr(retirement_lifecycle, "digest_pinned", stop)
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn()
    assert failed.value.report["error"] == "interrupted"
    assert failed.value.report["progress"] == first["progress"]
    assert "sensitive" not in json.dumps(failed.value.report)
    assert h.turn()["progress"]["files"] == 2


def test_standby_rejects_foreign_voter_recovery(standby):
    h = standby
    h.scope.update(
        version=4, voter_recovery=dict(path="unexpected", sha256="12" * 32, roster=[])
    )
    h.repin()
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn()
    assert failed.value.report["phase"] == "validate"


def test_standby_rejects_unrelated_live_store_inventory(standby):
    h = standby
    # An audit for a current directory is not proof of a retained seed.
    inventory = json.loads(h.inventory.read_bytes())
    row = inventory["copies"][0]
    row.update(format="directory_key", owner="unrelated")
    h.inventory.write_text(json.dumps(inventory))
    h.scope["scopes"][0]["inventory_sha256"] = sha(h.inventory)
    h.repin()
    advance_to(h.turn, "verify")
    with pytest.raises(operations.OperationFailed):
        h.turn()


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_metadata_only_rollout_requires_each_catalog_proof(tmp_path, backend):
    from recovery.authority import pin_file
    from recovery.replica_roster import RAFT_CATALOG_GROUP

    pin = dict(
        membership_format="catalog-groups-v1",
        groups={str(RAFT_CATALOG_GROUP): {}},
        order=["1", "2", "3"],
    )
    path = tmp_path / "catalog"
    recovery = dict(path=path, rolling=dict(cluster=pin))
    roster = SimpleNamespace(observations=pin_file)

    def check(proofs):
        raw = dict(
            voters=[
                dict(cluster="cluster", voter=str(i), restart={b + "_catalog": {}})
                for i, b in enumerate(proofs, 1)
            ]
        )
        path.write_text(json.dumps(raw))
        recovery["sha256"] = sha(path)
        retirement_lifecycle._require_voters(backend, ["cluster"], recovery, roster)

    check([backend] * 3)
    with pytest.raises(ValueError, match="missing catalog"):
        check([backend] * 2)
    with pytest.raises(ValueError, match="backend"):
        check([backend, "quepaxa" if backend == "raft" else "raft", backend])
    pin["groups"]["17"] = {}
    with pytest.raises(ValueError, match="membership"):
        check([backend] * 3)


def test_earlier_verified_transport_expiry_wins(voters, monkeypatch):
    h = voters
    observed = h.now
    reconcile = audit.reconcile

    def with_lease(*args, **kwargs):
        proof = reconcile(*args, **kwargs)
        proof["scopes"][1]["recovery_transport"] = dict(
            oldest_observation=observed.strftime("%Y-%m-%dT%H:%M:%SZ"),
            max_age_seconds=15,
        )
        return proof

    monkeypatch.setattr(audit, "reconcile", with_lease)
    approval = advance_to(h.turn, "retire")["required_approval"]
    done = h.turn(approval=approval)
    cutoff = observed + timedelta(seconds=15)
    assert audit.timestamp(done["evidence"]["retire"]["valid_until"]) == cutoff
    assert cutoff < audit.timestamp(h.scope["valid_until"])
    h.now = cutoff
    with pytest.raises(ValueError, match="expired"):
        h.turn("status")


def test_scope_only_cipher_target_cannot_hide_from_operator_plan(voters):
    h = voters
    local = next(row for row in h.scope["scopes"] if row["id"] == "local")
    local["retiring_archive_ciphers"] = ["aes256-gcm"]
    h.repin()
    with pytest.raises(operations.OperationFailed) as failure:
        h.turn()
    assert failure.value.report["phase"] == "validate"


def test_standby_approval_cannot_extend_expiry_during_verification(
    standby, monkeypatch
):
    h = standby
    proposal = advance_to(h.turn, "retire")
    real = subprocess.run

    def expire(args, **kwargs):
        response = real(args, **kwargs)
        h.now = audit.timestamp(h.scope["valid_until"])
        return response

    monkeypatch.setattr(subprocess, "run", expire)
    with pytest.raises(operations.OperationFailed) as failed:
        h.turn(approval=proposal["required_approval"])
    assert "retire" not in failed.value.report["evidence"]
