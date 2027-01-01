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

"""Qualify stopped detached envelopes without borrowing a live voter receipt."""

import fcntl
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation
from recovery import operation_control, operation_detached as detached, operations
from recovery.envelope_rotation import (
    control_inventory,
    storage_controls,
    InvalidRotation,
)
from recovery.stopped_rotation import locked_voter_root
import test_rewrap_stopped_voter

voter = test_rewrap_stopped_voter.voter


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def case(voter, tmp_path, monkeypatch):
    source = tmp_path / "donor"
    shutil.copytree(voter.root, source)
    stopped = json.loads(voter.plan.read_bytes())
    inventory = tmp_path / "copies.json"
    copies = []
    for name, row in stopped["stores"].items():
        directory = voter.root / name
        key = dict(
            ref=f"{stopped['root_id']}/{name}/directory.key",
            format="directory_key",
            path=str(directory / "directory.key"),
            owner=row["key_dependency"]["member"],
            sha256=row["sha256"],
            recovery_profile="retained",
        )
        copies.append(key)
        copies.extend(control_inventory(key, storage_controls(directory, {})))
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    limits = dict(max_rows=2, concurrency=1, memory_bytes=16 << 20, max_bytes=4 << 20)
    spec = dict(
        scope="detached_voter",
        antfly=sys.executable,
        root=str(voter.root),
        donor=str(source),
        frozen=detached.capture_copy(voter.root, source, stopped, limits),
        current=str(voter.rings[0]),
        successor=str(voter.rings[1]),
        plan=str(voter.plan),
        plan_sha256=_hash(voter.plan),
        inventory=str(inventory),
        inventory_sha256=_hash(inventory),
    )
    plan = dict(
        version=1,
        operation_id="ed" * 16,
        backend=stopped["backend"],
        operation="rewrap",
        spec=spec,
        limits=limits,
    )
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    checkpoint = state / (plan["operation_id"] + ".json")
    native = subprocess.run
    audits = []

    def verify(command, **options):
        if command[1] != "-B":
            if command[2] == "rewrap-directory-primary":
                # Both the mutation and every verification must observe the
                # same exclusive stopped-root fence as the native writer.
                with pytest.raises(InvalidRotation, match="still open"):
                    with locked_voter_root(voter.root):
                        pytest.fail("missing detached writer lease")
            return native(command, **options)
        pytest.fail("audit reader requires its own process group")

    @contextmanager
    def reader(command, **options):
        assert options["start_new_session"] is True
        (lease,) = options["pass_fds"]
        assert os.path.samestat(voter.root.lstat(), os.fstat(lease))
        with pytest.raises(InvalidRotation, match="still open"):
            with locked_voter_root(voter.root):
                pytest.fail("missing detached verification lease")
        assert command[2].name == "verify_retained_backup_keys.py"
        assert command[command.index("--retiring-key") + 1] == "old"
        assert command.count("--directory-envelope-root") == 3
        assert "--require-key-descriptors" in command
        assert 0 < int(command[command.index("--timeout") + 1]) <= 60
        for key in ("memory_bytes", "max_bytes", "max_rows"):
            option = "--" + key.replace("_", "-")
            assert int(command[command.index(option) + 1]) == limits[key]
        assert (
            float(command[command.index("--controller-deadline") + 1])
            == operation_control.current().deadline
        )
        profiles = json.loads(
            command[command.index("--keyring-profiles") + 1].read_bytes()
        )
        ring = Path(profiles["retained"]["keyring"])
        assert profiles == {"retained": {"keyring": str(ring)}}
        assert ring in voter.rings
        old = ring == voter.rings[0]
        audits.append(ring.name)
        rows = []
        for item in json.loads(command[3].read_bytes())["copies"]:
            path = Path(item["path"])
            owner = Path(item.get("envelope", item["path"])).parent
            original = stopped["stores"][str(owner.relative_to(voter.root))]
            assert item["sha256"] == _hash(path)
            assert (owner / "directory.key").read_bytes()[1] == int(not old)
            if "envelope" in item:
                assert item["envelope_sha256"] == _hash(Path(item["envelope"]))
            rows.append(
                dict(
                    ref=item["ref"],
                    format=item["format"],
                    expected_sha256=item["sha256"],
                    object_id=original["store_id"],
                    wrapping_key_id=ring.name,
                    status="requires_key" if old else "verified_other_key",
                    key_dependency=dict(
                        original["key_dependency"], key_reference=ring.name
                    ),
                )
            )
        report = dict(
            audit="retained-backup-keys",
            copies=rows,
            retiring_key="old",
            status="retirement_dependency" if old else "verified_clear",
            inventory_sha256=_hash(command[3]),
        )
        options["stdout"].write(json.dumps(report).encode())
        # A real child writes to the descriptor. Make the mock visible to
        # the parent's size check even with Python 3.14's larger buffer.
        options["stdout"].flush()

        def wait(*, timeout):
            assert 0 < timeout <= 0.25
            return int(old)

        yield SimpleNamespace(wait=wait)

    monkeypatch.setattr(subprocess, "run", verify)
    monkeypatch.setattr(subprocess, "Popen", reader)

    def run(action="advance", **kwargs):
        return operations.run(
            plan,
            checkpoint,
            operator_secret=b"d" * 32,
            action=action,
            adapter=encryption_operation.implementation(plan, checkpoint),
            **kwargs,
        )

    def advance_to(phase):
        report = run("status")
        for _ in range(10):
            if report["phase"] == phase:
                return report
            report = run(expected=report["checkpoint_sha256"])
        pytest.fail(f"did not reach {phase}")

    return SimpleNamespace(
        run=run,
        advance_to=advance_to,
        plan=plan,
        voter=voter,
        source=source,
        inventory=inventory,
        audits=audits,
        copies=copies,
        stopped=stopped,
        checkpoint=checkpoint,
    )


def test_copy_qualifies_successor_without_live_authority(case):
    run = case.run
    plan = run("plan")
    assert "/detached/" in plan["plan"]["scope"]
    assert plan["plan"]["dependencies"] == ["new", "old"]
    assert not case.checkpoint.exists()
    case.advance_to("execute")
    assert case.audits == ["old"] and not case.voter.writes
    state = run()
    assert len(case.voter.writes) == state["progress"]["files"] == 2
    assert run("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        run()
    assert not run("resume")["paused"]
    with pytest.raises(ValueError, match="changed since preview"):
        run(expected=state["checkpoint_sha256"])
    report = case.advance_to("complete")
    assert case.audits == ["old", "new", "new"]
    assert len(case.voter.writes) == report["progress"]["files"] == 5
    assert report["finished"] and run() == report == run("status")
    evidence = report["evidence"]
    assert evidence["verify"] == evidence["publish"]
    assert evidence["retire"] == dict(
        evidence["publish"], keys_destroyed=False, requires_fleet_reconciliation=True
    )
    assert evidence["publish"]["detached"] and evidence["publish"][
        "verified_copies"
    ] == len(case.copies)
    for field in ("requires_cold_rejoin", "rejoin_sha256", "placement_sha256", "voter"):
        assert field not in evidence["retire"]
    assert all(
        (
            case.source / path.relative_to(case.voter.root) / "directory.key"
        ).read_bytes()[1]
        == 0
        for path in case.voter.paths
    )
    assert str(case.voter.root) not in json.dumps(report)
    assert list(case.checkpoint.parent.iterdir()) == [case.checkpoint]


@pytest.mark.parametrize("action", ["cancel", "resume"])
def test_lost_receipt_reconciles_before_another_batch(case, monkeypatch, action):
    case.advance_to("execute")
    original = operations.Cursor.save

    def lost(cursor, **fields):
        if fields.get("phase") == "execute":
            raise SystemExit(75)
        return original(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lost)
        with pytest.raises(SystemExit):
            case.run()
    assert case.run("status")["claimed"] and len(case.voter.writes) == 2
    if action == "cancel":
        report = case.run("cancel")
        assert report["phase"] == "cancelled"
        receipt = report["evidence"]["cancel"]
        assert receipt["pending"] == 3 and receipt["files"] == 2
        assert receipt["retain_both_keyrings"] and not receipt["keys_destroyed"]
        assert case.run("cancel") == report and len(case.voter.writes) == 2
    else:
        assert case.run()["progress"]["files"] == len(case.voter.writes) == 2
        assert case.advance_to("complete")["progress"]["files"] == 5
        assert len(case.voter.writes) == 5


@pytest.mark.parametrize(
    "fault",
    [
        "mounted_donor",
        "copied_root",
        "shared_file",
        "extra_member",
        "payload",
        "old_key",
        "new_key",
        "source_control",
        "group",
    ],
)
def test_changed_copy_or_authority_aborts_before_write(case, fault):
    case.advance_to("execute")
    v = case.voter
    if fault in ("mounted_donor", "copied_root"):
        target = v.root if fault == "copied_root" else case.source
        other = target.with_name("other")
        target.rename(other)
        shutil.copytree(other, target)
    elif fault == "shared_file":
        os.link(case.source / "root_identity.checkpoint", v.root / "linked")
    elif fault == "extra_member":
        (v.paths[-1] / "unexpected").touch()
    elif fault == "payload":
        path = v.paths[-1] / "manifest.bin"
        path.write_bytes(b"different")
    elif fault == "source_control":
        (v.paths[-1] / "wal/index").write_bytes(b"different")
    elif fault == "group":
        (v.root / "group-80").mkdir()
    else:
        v.rings[int(fault == "new_key")].write_bytes(b"different")
    with pytest.raises(operations.OperationFailed):
        case.run()
    assert not v.writes


@pytest.mark.parametrize(
    "fault",
    [
        "foreign_owner",
        "different_root",
        "foreign_link",
        "missing_control",
        "wrong_backend",
        "hot_standby",
        "missing_envelope",
        "mixed_profiles",
    ],
)
def test_admission_requires_exact_inventory_and_backend(case, fault):
    spec = case.plan["spec"]
    copies = case.copies
    if fault == "foreign_owner":
        copies[0]["owner"] = "different"
    elif fault == "foreign_link":
        copies[1]["envelope"] = copies[-1]["envelope"]
    elif fault == "different_root":
        spec["donor"] = spec["root"]
    elif fault == "mixed_profiles":
        copies[1]["recovery_profile"] = "wrong"
    elif fault == "wrong_backend":
        case.plan["backend"] = (
            "raft" if case.plan["backend"] == "quepaxa" else "quepaxa"
        )
    elif fault == "hot_standby":
        case.plan["backend"] = "hot_standby"
    elif fault == "missing_control":
        copies.pop(1)
    else:
        copies.pop(0)
    case.inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    spec["inventory_sha256"] = _hash(case.inventory)
    with pytest.raises((ValueError, operations.OperationFailed)):
        case.advance_to("execute")
    assert not case.voter.writes


@pytest.mark.parametrize("write", [True, False])
def test_root_and_writer_lock_are_reacquired(case, write):
    path = case.voter.paths[-1] / "writer.lock"
    if write:
        path.touch()
    case.advance_to("execute")
    fd = os.open(path if write else case.voter.root, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(operations.OperationFailed):
            case.run()
        assert not case.voter.writes
    finally:
        os.close(fd)
    assert case.run()["progress"]["files"] == 2


def test_interrupt_checks_before_each_new_envelope(case):
    case.advance_to("execute")

    def deadline():
        if case.voter.writes:
            raise TimeoutError("turn limit")

    with pytest.raises(operations.OperationFailed) as failure:
        case.run(check_current=deadline)
    assert failure.value.report["error"] == "deadline"
    assert len(case.voter.writes) == 1
    assert case.run()["progress"]["files"] == len(case.voter.writes) == 1
    assert case.run()["progress"]["files"] == 3


@pytest.mark.parametrize("fault", ["deadline", "interrupted", "shutdown", "stale"])
def test_interrupted_audit_stops_descendants_under_the_copy_lease(
    case, monkeypatch, fault
):
    before = case.advance_to("prepare")
    events = []
    child = object()

    def current():
        if events:
            if fault == "deadline":
                raise TimeoutError("turn expired")
            raise InterruptedError("control withdrawn")

    @contextmanager
    def held(command, **options):
        (lease,) = options["pass_fds"]
        assert options["start_new_session"] is True
        assert os.path.samestat(case.voter.root.lstat(), os.fstat(lease))

        def wait(*, timeout):
            assert 0 < timeout <= 0.25
            events.append("waiting")
            if fault == "shutdown":
                raise KeyboardInterrupt
            if fault == "stale":
                # Keep the signed intent byte-identical. The displaced worker
                # must still release the verifier and leave the new file alone.
                replacement = case.checkpoint.with_suffix(".new")
                shutil.copyfile(case.checkpoint, replacement)
                replacement.chmod(0o600)
                replacement.replace(case.checkpoint)
            raise subprocess.TimeoutExpired(command, timeout)

        try:
            yield SimpleNamespace(pid=child, wait=wait)
        finally:
            events.append("reaped")

    def stop(group, sig):
        assert group is child and sig == signal.SIGKILL
        with pytest.raises(InvalidRotation, match="still open"):
            with locked_voter_root(case.voter.root):
                pytest.fail("lease released before shutdown")
        events.append("stopped")

    with monkeypatch.context() as patch:
        patch.setattr(subprocess, "Popen", held)
        patch.setattr(os, "killpg", stop)
        failure = {"stale": ValueError, "shutdown": KeyboardInterrupt}.get(
            fault, operations.OperationFailed
        )
        with pytest.raises(
            failure, match="checkpoint changed" if fault == "stale" else None
        ):
            case.run(check_current=current)
    assert events == ["waiting", "stopped", "reaped"]
    failed = case.run("status")
    assert failed["phase"] == "prepare" and failed["claimed"]
    assert failed["error"] == (None if fault in ("shutdown", "stale") else fault)
    assert failed["progress"] == before["progress"] and not failed["evidence"]
    assert list(case.checkpoint.parent.iterdir()) == [case.checkpoint]
    if fault == "interrupted":
        assert case.run("cancel")["phase"] == "cancelled"
    else:
        assert case.run()["phase"] == "execute"
    assert not case.voter.writes


def test_changed_control_during_audit_staging_prevents_launch(case, monkeypatch):
    case.advance_to("prepare")
    original = Path.write_bytes
    inventory = case.inventory.read_bytes()

    def stage(path, raw):
        size = original(path, raw)
        if path.name == "profiles.json":
            original(case.inventory, b"changed")
        return size

    with monkeypatch.context() as patch:
        patch.setattr(Path, "write_bytes", stage)
        with pytest.raises(operations.OperationFailed):
            case.run()
    assert not case.audits and not case.voter.writes
    case.inventory.write_bytes(inventory)
    assert case.run()["phase"] == "execute"


def test_directory_swap_after_preflight_does_not_count_as_a_receipt(case):
    case.advance_to("execute")
    case.run()
    path = case.voter.paths[0] / "directory.key"
    path.write_bytes(path.read_bytes()[:1] + b"\x00")
    with pytest.raises(operations.OperationFailed):
        case.run()
    assert len(case.voter.writes) == 2


@pytest.mark.parametrize("phase", ["prepare", "verify", "publish"])
@pytest.mark.parametrize("fault", ["missing", "verdict", "identity", "drift"])
def test_recheck_membership_and_recovery_at_each_boundary(
    case, phase, fault, monkeypatch
):
    case.advance_to(phase)
    original = detached._audit

    def changed(*args):
        report = original(*args)
        if fault == "missing":
            report["copies"].pop()
        elif fault == "verdict":
            report["copies"][-1]["status"] = "unverified"
        elif fault == "drift":
            (case.voter.paths[-1] / "directory.key").write_bytes(b"change")
        else:
            report["copies"][0]["object_id"] = "changed"
        return report

    monkeypatch.setattr(detached, "_audit", changed)
    with pytest.raises(operations.OperationFailed):
        case.run()
    report = case.run("status")
    assert report["phase"] == phase and report["claimed"]
    assert "publish" not in report["evidence"]
    assert len(case.voter.writes) == (0 if phase == "prepare" else 5)
    if phase == "publish":
        with pytest.raises(ValueError, match="publication already authorized"):
            case.run("cancel")


def test_invalid_scope_and_budget_cannot_open_any_writer(case):
    plan = case.plan
    budget = plan["limits"]["max_bytes"]
    plan["limits"]["max_bytes"] = 64
    with pytest.raises(ValueError, match="too large"):
        case.run()
    plan["limits"]["max_bytes"] = budget
    plan["spec"].pop("scope")
    with pytest.raises(ValueError):
        case.run()
    assert not case.voter.writes


def test_replaced_inventory_between_planning_and_admission(case):
    plan = case.plan
    adapter = detached.DetachedAdapter(plan, case.checkpoint)
    case.inventory.write_bytes(b"different")
    with pytest.raises(operations.OperationFailed):
        operations.run(
            plan, case.checkpoint, operator_secret=b"d" * 32, adapter=adapter
        )
    assert not case.voter.writes
