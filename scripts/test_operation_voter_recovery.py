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

"""Exercise both enrollment cohorts through the public recovery controller."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation
import rewrap_stopped_voter
import test_operation_detached as shared
from recovery import native, operation_detached as detached, operations
from recovery.operation_voter_recovery import VoterRecoveryAdapter, recovery_spec
from recovery.stopped_rotation import locked_voter_root

voter = shared.voter
case = shared.case


@pytest.fixture(autouse=True)
def budgeted_verifier(case, monkeypatch):
    # The detached voter fixture models verification with subprocess.run
    # and reserves Popen for its separate, leased audit process.
    def bounded(command, *, memory_bytes, read_check=None, **options):
        if read_check is not None:
            read_check()
        assert memory_bytes == case.plan["limits"]["memory_bytes"]
        return subprocess.run(command, **options)

    monkeypatch.setattr(native, "_bounded_report", bounded)


def _recovery(case, *, successor=False):
    v = case.voter
    inventory = case.inventory
    completion = None
    if successor:
        case.advance_to("complete")
        final = rewrap_stopped_voter.run(
            [*v.command, "--memory-bytes", str(case.plan["limits"]["memory_bytes"])]
        )
        completion = v.plan.with_name("rewrapped.json")
        completion.write_text(json.dumps(final))
        inventory = v.plan.with_name("rotated.json")
        inventory.write_text(
            json.dumps(
                detached._bind(
                    json.loads(case.inventory.read_bytes()), v.root, final["stores"]
                )
            )
        )
    case.audits.clear()
    spec = recovery_spec(
        root=v.root,
        donor=case.source,
        antfly=sys.executable,
        keyring=v.rings[int(successor)],
        stopped_plan=v.plan,
        inventory=inventory,
        limits=case.plan["limits"],
        completion=completion,
    )
    plan = dict(case.plan, operation_id="fa" * 16, operation="recover", spec=spec)
    checkpoint = case.checkpoint.with_name(plan["operation_id"] + ".json")

    def run(action="advance", **kwargs):
        adapter = encryption_operation.implementation(plan, checkpoint)
        assert isinstance(adapter, VoterRecoveryAdapter)
        return operations.run(
            plan,
            checkpoint,
            operator_secret=b"r" * 32,
            adapter=adapter,
            action=action,
            **kwargs,
        )

    def advance_to(phase):
        report = run("status")
        for _ in range(12):
            if report["phase"] == phase:
                return report
            report = run(expected=report["checkpoint_sha256"])
        pytest.fail(f"did not reach {phase}")

    return SimpleNamespace(
        run=run, advance_to=advance_to, spec=spec, plan=plan, checkpoint=checkpoint
    )


def _files(root):
    return {
        path.relative_to(root): (
            path.stat().st_ino,
            path.stat().st_mtime_ns,
            path.read_bytes(),
        )
        for path in root.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize("successor", [False, True])
def test_durable_verification_needs_only_active_cohort(case, successor, monkeypatch):
    v = case.voter
    recovery = _recovery(case, successor=successor)
    active = v.rings[int(successor)]
    inactive = v.rings[int(not successor)]
    inactive.rename(inactive.with_name("withdrawn"))
    assert str(inactive) not in json.dumps(recovery.plan)
    snapshot = (_files(v.root), _files(case.source), list(v.writes))
    commands = []
    original = subprocess.run

    def verify(command, **options):
        assert 0 < options["timeout"] <= 60
        if command[1] != "-B":
            assert command[1:3] == ["storage", "verify-directory-key"]
            assert command[-1] == active
            commands.append(command[3])
            with pytest.raises(ValueError, match="still open"):
                with locked_voter_root(v.root):
                    pytest.fail("missing stopped lease")
        return original(command, **options)

    monkeypatch.setattr(subprocess, "run", verify)
    preview = recovery.run("plan")
    assert preview["plan"]["dependencies"] == [active.name]
    assert not commands and not recovery.checkpoint.exists()
    recovery.advance_to("execute")
    assert recovery.run()["progress"]["files"] == len(commands) == 2
    assert recovery.run("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        recovery.run()
    assert not recovery.run("resume")["paused"]
    report = recovery.advance_to("complete")
    assert report["finished"] and report == recovery.run("status") == recovery.run()
    assert report["progress"]["batches"] == 3
    assert sorted(commands) == sorted(path / "directory.key" for path in v.paths)
    assert case.audits == [active.name, active.name]
    evidence = report["evidence"]
    row = evidence["publish"]
    assert evidence["verify"] == row
    assert evidence["retire"] == dict(
        row, keys_destroyed=False, requires_fleet_reconciliation=True
    )
    assert row["files"] == len(v.paths)
    assert row["verified_copies"] == len(case.copies)
    assert row["key_reference"] == active.name
    assert row["scope"] == "authenticated_primary_inventory" and row["detached"]
    assert row["copy_sha256"] == detached.digest(recovery.spec["frozen"])
    assert row["inventory_sha256"] == recovery.spec["inventory_sha256"]
    assert row["completion_sha256"] == recovery.spec.get("completion_sha256")
    assert row["stores_sha256"] == detached.digest(
        json.loads(
            Path(recovery.spec["completion"] if successor else v.plan).read_bytes()
        )["stores"]
    )
    for field in (
        "consensus_replay_verified",
        "serving_reads_verified",
        "retirement_authorized",
    ):
        assert row[field] is False
    assert (
        not {"voter", "rejoin_sha256", "requires_cold_rejoin", "placement_sha256"}
        & row.keys()
    )
    assert str(v.root) not in json.dumps(report)
    assert snapshot == (_files(v.root), _files(case.source), v.writes)


@pytest.mark.parametrize("action", ["cancel", "resume"])
def test_recovery_lost_reply_does_not_advance_unverified_prefix(
    case, action, monkeypatch
):
    recovery = _recovery(case)
    recovery.advance_to("execute")
    assert recovery.run()["progress"]["files"] == 2
    original = operations.Cursor.save

    def lost(cursor, **fields):
        if fields.get("phase") == "execute":
            raise SystemExit(75)
        return original(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lost)
        with pytest.raises(SystemExit):
            recovery.run()
    progress = recovery.run("status")
    assert progress["claimed"] and progress["progress"]["files"] == 2
    if action == "cancel":
        cancelled = recovery.run("cancel")
        assert cancelled["phase"] == "cancelled" and not case.audits
        assert cancelled["evidence"] == {
            "cancel": dict(
                detached=True,
                files=2,
                keys_destroyed=False,
                retirement_authorized=False,
            )
        }
    else:
        assert recovery.run()["progress"]["files"] == 4
        assert recovery.advance_to("complete")["progress"]["files"] == 5
    assert not case.voter.writes


@pytest.mark.parametrize("phase", ["execute", "verify", "publish", "retire"])
def test_same_bytes_on_a_new_inode_invalidates_recovery(case, phase):
    recovery = _recovery(case)
    recovery.advance_to(phase)
    if phase == "execute":
        assert recovery.run()["progress"]["files"] == 2
    envelope = case.voter.paths[0] / "directory.key"
    replacement = case.inventory.with_name("replaced")
    replacement.write_bytes(envelope.read_bytes())
    replacement.replace(envelope)
    with pytest.raises(operations.OperationFailed):
        recovery.run()
    assert recovery.run("status")["phase"] == phase
    assert not case.voter.writes


@pytest.mark.parametrize(
    "fault",
    [
        "wrong_backend",
        "hot_standby",
        "authority",
        "alias",
        "owner",
        "keyring",
        "marker",
        "unregistered_group",
        "missing_control",
    ],
)
def test_recovery_rejects_unenrolled_or_mixed_cohort(case, fault):
    v = case.voter
    if fault == "unregistered_group":
        # Consensus-only group directories may exist without a table.
        (v.root / "group-999" / "table-db").mkdir(parents=True)
    elif fault == "marker":
        (v.paths[1] / "wal.protection").write_bytes(b"x" * 64)
    elif fault == "missing_control":
        case.inventory.write_text(
            json.dumps(dict(version=1, copies=case.copies[2:] + [case.copies[0]]))
        )
    elif fault == "owner":
        rows = list(case.stopped["stores"].values())
        rows[0]["key_dependency"]["member"] = rows[1]["key_dependency"]["member"]
        v.plan.write_text(json.dumps(case.stopped))
    recovery = _recovery(case)
    if fault == "wrong_backend":
        recovery.plan["backend"] = (
            "raft" if recovery.plan["backend"] == "quepaxa" else "quepaxa"
        )
    elif fault == "hot_standby":
        recovery.plan["backend"] = "hot_standby"
    elif fault == "authority":
        recovery.spec["successor"] = str(v.rings[1])
    elif fault == "alias":
        recovery.spec["donor"] = recovery.spec["root"]
    elif fault == "keyring":
        recovery.spec["keyring"] = str(v.rings[1])
    with pytest.raises((ValueError, operations.OperationFailed)):
        recovery.advance_to("execute")
    assert not case.audits and not v.writes


@pytest.mark.parametrize(
    "fault",
    [
        "plan",
        "partial",
        "foreign",
        "missing",
        "store_id",
        "previous",
        "duplicate",
    ],
)
def test_recovery_binds_completion_to_the_exact_stopped_cohort(case, fault):
    recovery = _recovery(case, successor=True)
    path = Path(recovery.spec["completion"])
    final = json.loads(path.read_bytes())
    names = list(final["stores"])
    if fault == "plan":
        final["plan_sha256"] = "a" * 64
    elif fault == "partial":
        final["pending"] = names[:1]
    elif fault == "foreign":
        final["stores"]["extra"] = final["stores"][names[0]]
    elif fault == "missing":
        final["stores"].pop(names[0])
    elif fault == "store_id":
        final["stores"][names[0]]["store_id"] = "cc" * 16
    elif fault == "previous":
        final["stores"][names[0]] = case.stopped["stores"][names[0]]
    elif fault == "duplicate":
        first = final["stores"][names[0]]["store_id"]
        final["stores"][names[1]]["store_id"] = first
        case.stopped["stores"][names[1]]["store_id"] = first
        case.voter.plan.write_text(json.dumps(case.stopped))
        final["plan_sha256"] = recovery.spec["plan_sha256"] = shared._hash(
            case.voter.plan
        )
    path.write_text(json.dumps(final))
    recovery.spec["completion_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(ValueError):
        recovery.run("plan")
    assert not case.audits


@pytest.mark.parametrize("phase", ["execute", "verify", "publish"])
def test_missing_native_evidence_blocks_publication_and_retries(
    case, phase, monkeypatch
):
    recovery = _recovery(case)
    before = recovery.advance_to(phase)
    original = subprocess.run

    def fail(command, **options):
        result = original(command, **options)
        row = json.loads(result.stdout)
        row["store_id"] = "bb" * 16
        result.stdout = json.dumps(row)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(subprocess, "run", fail)
        patch.setattr(detached, "_run_audit", lambda *_: 2)
        with pytest.raises(operations.OperationFailed):
            recovery.run()
    report = recovery.run("status")
    assert report["phase"] == phase and "publish" not in report["evidence"]
    assert report["progress"] == before["progress"]
    assert recovery.advance_to("complete")["finished"]
    assert not case.voter.writes


@pytest.mark.parametrize("fault", ["reader", "checkpoint"])
def test_deadline_between_native_reads_replays_only_the_incomplete_batch(
    case, monkeypatch, fault
):
    recovery = _recovery(case)
    recovery.advance_to("execute")
    assert recovery.run()["progress"]["files"] == 2
    observed = []
    original = subprocess.run

    def read(command, **kwargs):
        observed.append(command[3])
        if fault == "reader" and len(observed) == 1:
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        return original(command, **kwargs)

    def check():
        if observed and fault == "checkpoint":
            raise TimeoutError("interrupted between enrolled stores")

    monkeypatch.setattr(subprocess, "run", read)
    with pytest.raises(operations.OperationFailed) as failure:
        recovery.run(check_current=check)
    assert failure.value.report["error"] == "deadline"
    assert len(observed) == 1
    assert recovery.run("status")["progress"]["files"] == 2
    assert recovery.run()["progress"]["files"] == 4
    assert len(observed) == 3 and observed[0] == observed[1] != observed[2]
    assert recovery.advance_to("complete")["finished"]
    assert not case.voter.writes


@pytest.mark.parametrize("fault", ["lease", "missing", "control", "receipt"])
def test_publish_reopens_the_whole_frozen_copy_before_acknowledgement(
    case, fault, monkeypatch
):
    recovery = _recovery(case)
    recovery.advance_to("publish")
    original = detached._audit

    def changed(*args):
        result = original(*args)
        if fault == "missing":
            result["copies"].pop()
        elif fault == "control":
            result["copies"][1]["object_id"] = "c" * 32
        elif fault == "receipt":
            result["inventory_sha256"] = "a" * 64
        return result

    if fault == "lease":
        with (
            locked_voter_root(case.voter.root),
            pytest.raises(operations.OperationFailed),
        ):
            recovery.run()
    else:
        with monkeypatch.context() as patch:
            patch.setattr(detached, "_audit", changed)
            with pytest.raises(operations.OperationFailed):
                recovery.run()
    failed = recovery.run("status")
    assert failed["claimed"] and failed["phase"] == "publish"
    assert failed["evidence"].keys() == {"verify"}
    report = recovery.advance_to("complete")
    assert report["evidence"]["publish"] == failed["evidence"]["verify"]
    assert not case.voter.writes


def test_recovery_rejects_substituted_completion_after_plan_approval(case):
    recovery = _recovery(case, successor=True)
    adapter = VoterRecoveryAdapter(recovery.plan, recovery.checkpoint)
    path = Path(recovery.spec["completion"])
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(operations.OperationFailed):
        operations.run(
            recovery.plan,
            recovery.checkpoint,
            operator_secret=b"r" * 32,
            adapter=adapter,
        )
    assert not case.audits
    with pytest.raises(ValueError, match="unapproved"):
        recovery.run("status")


def test_combined_metadata_budget_precedes_native_access(case):
    recovery = _recovery(case, successor=True)
    limits = dict(case.plan["limits"])
    limits["max_bytes"] = (
        sum(
            Path(recovery.spec[name]).stat().st_size
            for name in ("plan", "inventory", "completion")
        )
        - 1
    )
    recovery.plan["limits"] = limits
    with pytest.raises(ValueError, match="too large"):
        recovery.run("plan")
    with pytest.raises(ValueError, match="too large"):
        recovery_spec(
            root=case.voter.root,
            donor=case.source,
            antfly=sys.executable,
            keyring=case.voter.rings[1],
            stopped_plan=case.voter.plan,
            inventory=recovery.spec["inventory"],
            completion=recovery.spec["completion"],
            limits=limits,
        )
    assert not case.audits and not recovery.checkpoint.exists()
