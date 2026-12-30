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

import hashlib
import json
import os
import sys

import pytest

import rewrap_stopped_raft_snapshots as rotation
from recovery.key_dependency import snapshot_identity
from test_collect_raft_snapshot_inventory import voter


@pytest.fixture
def stopped(tmp_path, monkeypatch):
    root, owner, scope = voter(tmp_path, 4)
    args = [
        "--antfly",
        sys.executable,
        "--root",
        str(root),
        "--owner",
        owner,
        "--transfer-scope",
        scope,
        "--wal",
    ]
    for i, name in enumerate(("old", "new", "transfer"), start=1):
        path = tmp_path / name
        path.write_text(
            json.dumps(dict(active=name, keys=[dict(id=name, key=f"{i:02x}" * 32)]))
        )
        path.chmod(0o600)
        if i == 3:
            args.append("--transfer-keyring")
        args.append(str(path))
    writes = []

    def verify(binary, directory, identity, ring, allowed):
        assert identity == owner and ring.name == "old" and "old" in allowed
        return dict(
            format="directory_key",
            store_id="ba" * 16,
            index_format="primary",
            required_wal_cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            sha256=hashlib.sha256(
                (directory / "directory.key").read_bytes()
            ).hexdigest(),
            wrapping_key_id="old",
            key_dependency=dict(
                version=1,
                role="directory",
                scope="antfly/directory-primary-key/v1",
                member=owner,
                revision=1,
                key_reference="old",
                key_version=None,
                cipher="aes256-gcm",
                recovery="cold_reopen_and_read",
            ),
        )

    monkeypatch.setattr(rotation, "verify", verify)
    monkeypatch.setattr(rotation, "authenticate_controls", lambda *args: None)

    def native(command, timeout):
        _, _, op, path, *rest = command
        assert rest[-6:-2] == [
            "--transfer-keyring",
            tmp_path / "transfer",
            "--transfer-scope",
            scope,
        ]
        changed = op == "rewrap-raft-snapshot"
        if changed:
            writes.append(path)
            candidate = path.with_suffix(".stage")
            candidate.write_bytes(path.read_bytes() + b"rotated")
            candidate.replace(path)
        ring = "new" if path.read_bytes().endswith(b"rotated") else "old"
        assert rest[2 if changed else 1].name == ring
        suite = "aes256-gcm"
        row = dict(
            format="raft_snapshot",
            owner=owner,
            index=27,
            term=2,
            changed=changed,
            wrapping_key_id=ring,
            transfer_scope=scope,
            cipher=suite,
            envelope_cipher=suite,
            digest="aa" * 32,
            ciphertext_digest="bb" * 32,
            size_bytes=path.stat().st_size,
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            transfer_materialization="cd" * 16,
            primary_key_id=None,
            frozen_key_id=None,
            witness_key_id=None,
            payload_key_id="transfer",
        )
        identity, member = snapshot_identity(row)
        dep = row["key_dependency"] = dict(
            version=1,
            role="raft_snapshot",
            scope=identity,
            member=member,
            revision=1,
            key_reference=ring,
            key_version=None,
            cipher=suite,
            recovery="cold_reopen_and_read",
        )
        absent = dict(primary=None, frozen=None, witness=None)
        row["transfer_ciphers"] = dict(
            absent, payload=dict(cipher=suite, envelope_cipher=suite)
        )
        row["transfer_dependencies"] = dict(
            absent,
            payload=dict(
                dep,
                role="raft_transfer_payload",
                scope="antfly/data-raft/apply-snapshot/v1",
                member=f"{scope}/group-17/index-27",
                key_reference="transfer",
            ),
        )
        return row

    monkeypatch.setattr(rotation, "native_report", native)
    plan = tmp_path / "plan"
    receipt = rotation.run(args)
    assert len(receipt["pending"]) == 2 and not writes
    plan.write_text(json.dumps(receipt))
    args.extend(
        [
            "--plan",
            str(plan),
            "--expect-plan-sha256",
            hashlib.sha256(plan.read_bytes()).hexdigest(),
        ]
    )
    return root, args, writes


def test_resume_each_retained_name(stopped):
    root, args, writes = stopped
    for count in (1, 0, 0):
        result = rotation.run([*args, "--advance"])
        assert len(result["pending"]) == count
        assert rotation.run(args) == result
    assert sorted(writes) == sorted((root / "snapshots").rglob("*.snap"))


@pytest.mark.parametrize("fault", [None, "drop", "reply", "retry"])
def test_return_approval_persists_across_snapshot_rewrap(
    stopped, tmp_path, monkeypatch, fault
):
    from test_verify_retained_backup_keys import history_transfer

    _, args, writes = stopped
    original = rotation.native_report
    binding = dict(
        cut=25, plan_sha256="ef" * 32, receipt_set_sha256="cd" * 32, receipt_count=3
    )

    def native(command, timeout):
        row = original(command, timeout)
        row.update(
            history_transfer(
                group=17,
                backend="raft",
                index=row["index"],
                scope=row["transfer_scope"],
            )
        )
        for role, descriptor in row["transfer_dependencies"].items():
            row[f"{role}_key_id"] = descriptor["key_reference"] = "transfer"
        row["native_return"] = dict(binding)
        if fault == "reply" and row["changed"]:
            row["native_return"]["receipt_count"] += 1
        if writes and not row["changed"] and row["wrapping_key_id"] == "new":
            if fault == "drop":
                row.pop("native_return")
            elif fault == "retry":
                row["native_return"]["receipt_set_sha256"] = "ff" * 32
        return row

    monkeypatch.setattr(rotation, "native_report", native)
    plan = tmp_path / "plan"
    plan.write_text(json.dumps(rotation.run(args[: args.index("--plan")])))
    args[-1] = hashlib.sha256(plan.read_bytes()).hexdigest()
    if fault == "reply":
        with pytest.raises(ValueError, match="rewrap changed snapshot identity"):
            rotation.run([*args, "--advance"])
    else:
        assert len(rotation.run([*args, "--advance"])["pending"]) == 1
        if fault:
            with pytest.raises(ValueError, match="snapshot differs from approved cut"):
                rotation.run([*args, "--advance"])
        else:
            done = rotation.run([*args, "--advance"])
            assert not done["pending"] and rotation.run(args) == done
            assert all(
                row["native_return"] == binding for row in done["snapshots"].values()
            )
    assert len(writes) == (1 if fault else 2)


@pytest.mark.parametrize(
    "change",
    [
        "scope",
        "plan",
        "key",
        "wal",
        "missing",
        "extra",
        "last_transfer",
        "replaced_cut",
    ],
)
def test_full_preflight_before_first_write(stopped, tmp_path, monkeypatch, change):
    root, args, writes = stopped
    active = root / "snapshots/state-27-2.snap"
    if change == "scope":
        args[args.index("--transfer-scope") + 1] = "ab" * 16
    elif change == "plan":
        args[-1] = "01" * 32
    elif change == "key":
        (tmp_path / "transfer").write_bytes((tmp_path / "old").read_bytes())
    elif change == "wal":
        (root / "raft-log/state-wal/wal/0001.log").touch()
    elif change == "missing":
        active.unlink()
    elif change == "extra":
        (active.parent / "retained" / ("cd" * 32 + ".snap")).hardlink_to(active)
    else:
        # A distinct physical copy must be checked even with identical bytes.
        independent = tmp_path / "second"
        independent.write_bytes(active.read_bytes())
        independent.replace(active)
        real = rotation.native_report

        def inspect(command, timeout):
            row = real(command, timeout)
            if command[3] == active:
                if change == "last_transfer":
                    row["transfer_dependencies"]["payload"]["member"] = "other"
                else:
                    row["ciphertext_digest"] = "ff" * 32
            return row

        monkeypatch.setattr(rotation, "native_report", inspect)
    with pytest.raises(ValueError):
        rotation.run([*args, "--advance"])
    assert writes == []


@pytest.mark.parametrize("interrupt", [False, True])
def test_batched_resume_after_atomic_replace(stopped, monkeypatch, interrupt):
    root, args, writes = stopped
    real = rotation.native_report

    def fail_after_rename(command, timeout):
        receipt = real(command, timeout)
        if receipt["changed"]:
            raise TimeoutError
        return receipt

    advance = [*args, "--advance", "--batch-size", "2"]
    if interrupt:
        with monkeypatch.context() as patch:
            patch.setattr(rotation, "native_report", fail_after_rename)
            with pytest.raises(TimeoutError):
                rotation.run(advance)
        assert len(rotation.run(args)["pending"]) == 1
    result = rotation.run(advance)
    assert result["pending"] == []
    assert rotation.run(advance) == result
    assert sorted(writes) == sorted((root / "snapshots").rglob("*.snap"))


@pytest.mark.parametrize("interrupted", [1, 2], ids=("retained", "live"))
@pytest.mark.parametrize("advance", [False, True], ids=("inspect", "continue"))
@pytest.mark.parametrize("barrier", ["retained", "snapshots"])
def test_uncertain_snapshot_rename_needs_durable_retry(
    stopped, monkeypatch, interrupted, advance, barrier
):
    root, args, writes = stopped
    native = rotation.native_report

    def lost_reply(command, timeout):
        receipt = native(command, timeout)
        if receipt["changed"] and len(writes) == interrupted:
            raise TimeoutError("lost snapshot rename reply")
        return receipt

    with monkeypatch.context() as patch:
        patch.setattr(rotation, "native_report", lost_reply)
        with pytest.raises(TimeoutError, match="lost snapshot rename reply"):
            rotation.run([*args, "--advance", "--batch-size", "2"])
    assert len(writes) == interrupted
    snapshots = root / "snapshots"
    retained = snapshots / "retained"
    sync = os.fsync
    barriers = []

    def observe(fd):
        for directory in (retained, snapshots):
            if os.path.samestat(os.fstat(fd), directory.stat()):
                barriers.append(directory.name)
                if directory.name == barrier:
                    raise OSError("unconfirmed snapshot publication")
        sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", observe)
        with pytest.raises(OSError, match="unconfirmed snapshot publication"):
            rotation.run([*args, "--advance"] if advance else args)
        assert len(writes) == interrupted
        barrier = None
        barriers.clear()
        resumed = rotation.run(args)
        assert barriers == ["retained", "snapshots"]
        assert len(resumed["pending"]) == 2 - interrupted
    assert len(writes) == interrupted
    complete = rotation.run([*args, "--advance"])
    assert not complete["pending"] and rotation.run(args) == complete
    assert sorted(writes) == sorted(snapshots.rglob("*.snap"))


@pytest.mark.parametrize("fault", ["approval", "generation", "lock"])
def test_snapshot_retry_rechecks_approval_before_next_name(
    stopped, tmp_path, monkeypatch, fault
):
    root, args, writes = stopped
    rotation.run([*args, "--advance"])
    retained = root / "snapshots/retained"
    sync = os.fsync

    def withdraw(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), retained.stat()):
            if fault == "lock":
                lock = root / "quepaxa-replica.lock"
                lock.rename(tmp_path / "displaced.lock")
                lock.touch()
            else:
                path = tmp_path / "plan" if fault == "approval" else writes[0]
                replacement = tmp_path / "replacement"
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", withdraw)
        with pytest.raises(ValueError, match="changed"):
            rotation.run([*args, "--advance"])
    assert len(writes) == 1


@pytest.mark.parametrize("change", ["contents", "relink"])
def test_recheck_installed_snapshot_before_next_name(
    stopped, monkeypatch, tmp_path, change
):
    root, args, writes = stopped
    native = rotation.native_report
    advance = [*args, "--advance", "--batch-size", "2"]
    live = root / "snapshots/state-27-2.snap"
    original = live.read_bytes()
    expected = None

    def disturb(command, timeout):
        nonlocal expected
        receipt = native(command, timeout)
        if receipt["changed"] and len(writes) == 1:
            target = writes[0]
            expected = target.read_bytes()
            # The installed path still has the expected size and frame header.
            if change == "contents":
                target.write_bytes(expected[:-1] + b"!")
        return receipt

    pin = rotation.pin_inventory_file

    def relink(path, generation, cache):
        result = pin(path, generation, cache)
        if change == "relink" and path == writes[0]:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(expected)
            replacement.replace(path)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(rotation, "native_report", disturb)
        patch.setattr(rotation, "pin_inventory_file", relink)
        with pytest.raises(ValueError, match="changed during rotation"):
            rotation.run(advance)
    assert len(writes) == 1
    assert live.read_bytes() == original
    # Once the verified retained image is back, resume at the untouched name.
    writes[0].write_bytes(expected)
    assert rotation.run(advance)["pending"] == []
    assert len(writes) == 2 and writes[1] == live


def test_recheck_remaining_snapshot_between_batch_writes(stopped, monkeypatch):
    root, args, writes = stopped
    real = rotation.native_report

    def change_next(command, timeout):
        receipt = real(command, timeout)
        if receipt["changed"]:
            (root / "snapshots/state-27-2.snap").write_bytes(b"changed")
        return receipt

    monkeypatch.setattr(rotation, "native_report", change_next)
    with pytest.raises(ValueError, match="changed during rotation"):
        rotation.run([*args, "--advance", "--batch-size", "2"])
    assert len(writes) == 1


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "wrong_voter",
        "not_rolling",
        "missing_wal",
        "wrong_successor",
        "wrong_store",
        "unrotated_wal",
        "empty_wal",
        "empty_mount",
        "empty_source",
        "empty_retained_keyring",
        "missing_name",
        "changed_frame",
        "changed_cut",
        "missing_receipt",
        "pending",
        "scope",
        "stale_plan",
    ],
)
def test_retirement_replays_approved_snapshot_cut(stopped, tmp_path, fault):
    from copy import deepcopy
    from recovery import raft_rotation

    root, args, _ = stopped
    plan = json.loads((tmp_path / "plan").read_bytes())
    completion = rotation.run([*args, "--advance", "--batch-size", "2"])
    pin = dict(root=str(root), plan_sha256=args[-1], completion_sha256="cd" * 32)
    entry = dict(
        inventory=tmp_path / "inventory",
        raft_snapshot_transfer_scopes=[plan["transfer_scope"]],
        raft_snapshot_rotations=[pin],
    )
    copies = rotation.collect([(root, plan["owner"], plan["transfer_scope"])])["copies"]
    wal = next(item["ref"] for item in copies if item["format"] == "directory_key")
    if fault != "unrotated_wal":
        next(item for item in copies if item["ref"] == wal)["sha256"] = "bb" * 32
    receipts = [
        dict(
            ref=wal,
            wrapping_key_id="new",
            object_id=("cc" if fault == "wrong_store" else "ba") * 16,
        )
    ]
    for name, row in completion["snapshots"].items():
        receipts.append(dict(deepcopy(row), ref=name))
    active = "snapshots/state-27-2.snap"
    if fault == "wrong_successor":
        receipts[0]["wrapping_key_id"] = "old"
    elif fault == "empty_wal":
        next(item for item in copies if item["ref"] == wal)["sha256"] = "0" * 64
    elif fault == "empty_mount":
        for document in (plan, completion):
            document["mount_sha256"] = hashlib.sha256(b"").hexdigest()
    elif fault == "empty_source":
        plan["snapshots"][active]["sha256"] = hashlib.sha256(b"").hexdigest()
    elif fault == "empty_retained_keyring":
        for document in (plan, completion):
            document["rings"]["current"]["sha256"] = hashlib.sha256(b"").hexdigest()
    elif fault == "missing_name":
        del completion["snapshots"][active]
        del plan["snapshots"][active]
        plan["pending"].remove(active)
    elif fault == "changed_frame":
        plan["snapshots"][active]["ciphertext_digest"] = "ed" * 32
    elif fault == "changed_cut":
        receipts[1]["index"] += 1
    elif fault == "missing_receipt":
        receipts.pop()
    elif fault == "pending":
        completion["pending"] = [active]
    elif fault == "scope":
        entry["raft_snapshot_transfer_scopes"] = ["aa" * 16]
    elif fault == "stale_plan":
        completion["plan_sha256"] = "aa" * 32

    def check():
        result = raft_rotation.reconcile(
            entry,
            copies,
            dict(copies=receipts),
            lambda pin, field: deepcopy(plan if field == "plan" else completion),
            {},
        )
        member = dict(
            data_root_id="af" * 16,
            voter="3" if fault == "wrong_voter" else "4",
            stores={} if fault == "missing_wal" else {wal: "new"},
        )
        raft_rotation.require_live_roster(
            result, [member], None if fault == "not_rolling" else {"cluster": {}}
        )
        return result

    if fault:
        with pytest.raises((ValueError, KeyError)):
            check()
    else:
        (observed,) = check()
        assert observed["predecessors"] == ["old"]
        assert observed["snapshots"] == sorted(plan["snapshots"])


def test_rotated_voter_mount_and_restart_evidence(stopped, tmp_path):
    import shutil
    from recovery import raft_rotation
    from recovery.evidence import (
        RecoveryReceiptIndex,
        file_generation,
        raft_snapshot_uses,
        voter_key_index,
    )
    from recovery.generations import current_generations
    from recovery.restart_files import RestartFiles

    root, args, _ = stopped
    plan = json.loads((tmp_path / "plan").read_bytes())
    completed = rotation.run([*args, "--advance", "--batch-size", "2"])
    wal = root / "raft-log/state-wal/directory.key"
    wal.write_bytes(b"successor envelope")
    inventory = rotation.collect([(root, plan["owner"], plan["transfer_scope"])])
    path = tmp_path / "inventory.json"
    path.write_text(json.dumps(inventory))
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=path.name,
        inventory_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
    )
    item = next(row for row in inventory["copies"] if row["format"] == "directory_key")
    ref = item["ref"]
    digest = item["sha256"]
    audit = dict(
        ref=ref,
        object_id=plan["wal_receipt"]["store_id"],
        wrapping_key_id="new",
        expected_sha256=digest,
    )
    cuts = [
        dict(row, ref=name, expected_sha256=row["sha256"])
        for name, row in completed["snapshots"].items()
    ]
    entry = dict(
        inventory=path,
        raft_snapshot_transfer_scopes=[plan["transfer_scope"]],
        raft_snapshot_rotations=[
            dict(root=str(root), plan_sha256=args[-1], completion_sha256="bc" * 32)
        ],
    )
    (summary,) = raft_rotation.reconcile(
        entry,
        inventory["copies"],
        dict(copies=[audit, *cuts]),
        lambda pin, field: dict(plan if field == "plan" else completed),
        {},
    )
    pin = raft_rotation.restart_pin(summary)
    index = voter_key_index(
        {"cluster": {"order": ["4"]}},
        {("cluster", "4"): dict(scope_id="local", stores={ref: "new"})},
        {"local": {ref: audit}},
        raft_packages={("local", ref): list(raft_snapshot_uses(cuts))},
        snapshot_pins={("local", ref): pin},
    )
    assert [
        use["raft_snapshot_rotation"]
        for uses in index.values()
        for use in uses
        if "raft_snapshot_rotation" in use
    ] == [pin]
    assert {use["snapshot_ref"] for use in index["transfer"]} == set(
        completed["snapshots"]
    )
    recovery = RecoveryReceiptIndex()
    row = dict(resource=dict(format="directory_key", ref=ref), sha256=digest)
    recovery.register(row)
    receipt = dict(
        recovered_at="2026-12-24T00:00:00Z",
        cluster="cluster",
        voter="4",
        rollout="one",
        stores={ref: dict(store_id=audit["object_id"], envelope_sha256=digest)},
    )
    recovery.voter(ref, receipt, "fa" * 32, None, snapshot_pin=pin)
    assert row["voter_recovery"]["raft_snapshot_rotation"] == pin
    files = RestartFiles(tmp_path, [scope])
    observed = files.check("cluster", ["4"], index)
    raft_rotation.check_mounts([summary], dict(observed))
    previous = tmp_path / "previous"
    root.rename(previous)
    shutil.copytree(previous, root)
    assert not current_generations(observed)
    with pytest.raises(ValueError, match="mounted Raft voter"):
        raft_rotation.check_mounts([summary], {root: file_generation(root.stat())})
    with pytest.raises(ValueError, match="restart voter"):
        files.check("cluster", ["4"], index)


def test_preflight_reuses_only_unchanged_physical_snapshots(stopped, monkeypatch):
    root, args, writes = stopped
    calls = []
    real = rotation.native_report

    def count(command, timeout):
        if command[2] == "verify-raft-snapshot":
            calls.append(command[3])
        return real(command, timeout)

    monkeypatch.setattr(rotation, "native_report", count)
    for _ in range(2):
        calls.clear()
        result = rotation.run(args)
        assert len(calls) == 1 and len(result["pending"]) == 2
    calls.clear()
    rotation.run([*args, "--advance"])
    assert len(calls) == len(writes) == 1
    calls.clear()
    result = rotation.run([*args, "--advance"])
    assert result["pending"] == []
    assert (
        sorted(calls) == sorted(writes) == sorted((root / "snapshots").rglob("*.snap"))
    )


def test_relinked_name_stops_preflight_before_advance(stopped, monkeypatch):
    root, args, writes = stopped
    real = rotation.native_report
    active = root / "snapshots/state-27-2.snap"

    def change_link(command, timeout):
        receipt = real(command, timeout)
        if command[3].parent.name == "retained":
            data = active.read_bytes()
            active.unlink()
            active.write_bytes(data)
        return receipt

    monkeypatch.setattr(rotation, "native_report", change_link)
    with pytest.raises(ValueError, match="changed during preflight"):
        rotation.run([*args, "--advance"])
    assert writes == []


def test_post_batch_hashes_only_changed_generations(stopped, tmp_path, monkeypatch):
    import os
    from pathlib import Path

    root, args, _ = stopped
    active = root / "snapshots/state-27-2.snap"
    replacement = tmp_path / "independent"
    replacement.write_bytes(active.read_bytes())
    replacement.replace(active)
    opens = []
    real_open = os.open

    def count(path, flags, *args, **kwargs):
        if isinstance(path, Path) and path.suffix == ".snap":
            opens.append(path)
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", count)
    progress = rotation.run([*args, "--advance"])
    assert progress["pending"] == ["snapshots/state-27-2.snap"]
    # Each original is read once. Only the new inode requires a new digest.
    assert len(opens) == 3 and opens.count(active) == 1


def test_snapshot_rotation_excludes_native_runtime(stopped):
    import fcntl
    from recovery.envelope_rotation import InvalidRotation

    root, args, writes = stopped
    with (root / "quepaxa-replica.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for command in (args[: args.index("--plan")], args, args + ["--advance"]):
            with pytest.raises(InvalidRotation, match="still open"):
                rotation.run(command)
    assert not writes
    assert rotation.run(args)["pending"]


@pytest.mark.parametrize("committed", [0, 1, 2])
def test_snapshot_approval_withdrawn_during_scan(
    stopped, tmp_path, monkeypatch, committed
):
    root, args, writes = stopped
    plan = tmp_path / "plan"
    approved = plan.read_bytes()
    advance = [*args, "--advance", "--batch-size", "2"]
    scan = rotation.directory_envelope_members
    native = rotation.native_report
    sync = rotation.os.fsync
    inspected = synced = False

    def observe(*args):
        nonlocal inspected
        result = native(*args)
        inspected = True
        return result

    def after_sync(fd):
        nonlocal synced
        sync(fd)
        synced = True

    def withdraw(*args, **kwargs):
        members = scan(*args, **kwargs)
        # After preflight, between two writes, or after the publication sync.
        if inspected and len(writes) == committed and (committed < 2 or synced):
            plan.write_bytes(approved + b" ")
        return members

    with monkeypatch.context() as fault:
        fault.setattr(rotation, "native_report", observe)
        fault.setattr(rotation.os, "fsync", after_sync)
        fault.setattr(rotation, "directory_envelope_members", withdraw)
        with pytest.raises(ValueError, match="rotation inputs changed"):
            rotation.run(advance)
    assert len(writes) == committed
    with pytest.raises(ValueError, match="unapproved"):
        rotation.run(advance)
    plan.write_bytes(approved)
    assert len(rotation.run(args)["pending"]) == 2 - committed
    assert rotation.run(advance)["pending"] == []
    assert sorted(writes) == sorted((root / "snapshots").rglob("*.snap"))


@pytest.mark.parametrize(
    "flags,reason",
    [
        (["--batch-size", "2", "--max-rows", "1"], "row limit"),
        (["--max-bytes", "1"], "byte limit"),
        (["--memory-bytes", "1048576"], "maintenance limits"),
        (["--timeout-seconds", "-1"], "lifecycle timeout"),
    ],
)
def test_stopped_snapshot_admits_limits_before_replacement(stopped, flags, reason):
    _, args, writes = stopped
    with pytest.raises(ValueError, match=reason):
        rotation.run([*args, "--advance", *flags])
    assert not writes


def test_snapshot_commands_spend_the_remaining_turn(stopped, monkeypatch):
    _, args, writes = stopped
    native = rotation.native_report
    timeouts = []

    def report(command, timeout):
        timeouts.append(timeout)
        return native(command, timeout)

    monkeypatch.setattr(rotation, "native_report", report)
    rotation.run([*args, "--advance", "--timeout-seconds", "10"])
    assert len(writes) == 1 and len(timeouts) > 1
    assert all(0 < value <= 10 for value in timeouts)
    assert sorted(timeouts, reverse=True) == timeouts
