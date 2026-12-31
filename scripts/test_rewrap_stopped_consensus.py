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

"""Bounded offline rotation of QuePaxa data WALs and apply stores."""

import hashlib
import json
import subprocess
import sys
from types import SimpleNamespace

import pytest

import rewrap_stopped_consensus as rotate
from recovery.quepaxa import data_directories
from test_collect_quepaxa_data_inventory import ROOT, SCOPE, SHARDS, replica


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def voter(tmp_path, monkeypatch):
    _, root, *_ = replica(tmp_path, 4)
    targets = data_directories(4, SCOPE.encode().hex(), ROOT, SHARDS)
    active = {t.path: t for t in targets if t.role in ("wal", "data")}
    primary = {
        t.path: digest(root / t.path / "directory.key")
        for t in targets
        if t.role == "primary"
    }
    command = [
        "--antfly",
        sys.executable,
        "--root",
        str(root),
        "--node",
        "4",
        "--incarnation",
        SCOPE,
        "--root-id",
        ROOT,
    ]
    for shard in SHARDS:
        command.extend(
            ["--shard", str(shard.group), str(shard.application), str(shard.epoch)]
        )
    rings = {}
    for i, role in enumerate(("wal", "data")):
        command.append("--" + role)
        rings[role] = []
        for j in (0, 1):
            key = f"{role}-{j}"
            path = tmp_path / key
            path.write_text(
                json.dumps(
                    dict(
                        active=key, keys=[dict(id=key, key=f"{2 * i + j + 1:02x}" * 32)]
                    )
                )
            )
            path.chmod(0o600)
            rings[role].append(path)
            command.append(str(path))
    for name in active:
        (root / name / "payload").write_bytes(name.encode())
    state = SimpleNamespace(
        root=root,
        command=command,
        active=active,
        primary=primary,
        writes=[],
        denied=set(),
        lose_reply=False,
    )

    def native(argv, **options):
        _, storage, op, path, *args = argv
        assert storage == "storage"
        if op == "verify-directory-manifest":
            envelope, owner, ring, kind, mid, seq = args
            assert mid == seq == "0"
        elif op == "verify-directory-key":
            envelope = path
            owner, ring = args
        else:
            assert op == "rewrap-directory-primary"
            envelope = path / "directory.key"
            owner, current, successor = args
        name = str(envelope.parent.relative_to(root))
        target = active[name]
        assert owner == target.owner
        old, new = rings[target.role]
        wrapped = envelope.read_bytes()
        assert wrapped in (name.encode(), name.encode() + b"-new")
        changed = wrapped.endswith(b"-new")
        if op == "rewrap-directory-primary":
            assert (current, successor) == (old, new)
            assert not changed
            replacement = envelope.with_suffix(".tmp")
            replacement.write_bytes(wrapped + b"-new")
            replacement.replace(envelope)
            state.writes.append(name)
            if state.lose_reply:
                state.lose_reply = False
                raise subprocess.TimeoutExpired(argv, 60)
            return subprocess.CompletedProcess(argv, 0)
        if options["check"] is False:
            assert changed and op == "verify-directory-key" and ring == old
            state.denied.add(name)
            return subprocess.CompletedProcess(
                argv, 1, stdout=b"", stderr=b"antfly storage: key (error.Unavailable)\n"
            )
        assert ring == (new if changed else old)
        if op == "verify-directory-manifest":
            assert kind in ("wal_current", "wal_protection")
            result = dict(
                format="directory_manifest_artifact",
                kind=kind,
                manifest_id=0,
                sequence=0,
                aes256_gcm_frames=0,
                sha256=digest(path),
                envelope_sha256=digest(envelope),
            )
        else:
            result = dict(
                format="directory_key",
                store_id=hashlib.sha256(name.encode()).hexdigest()[:32],
                index_format="primary",
                required_wal_cipher="aes256-gcm",
                envelope_cipher="aes256-gcm",
                sha256=digest(envelope),
                wrapping_key_id=ring.name,
                key_dependency=dict(
                    version=1,
                    role="directory",
                    scope="antfly/directory-primary-key/v1",
                    member=owner,
                    revision=1,
                    key_reference=ring.name,
                    key_version=None,
                    cipher="aes256-gcm",
                    recovery="cold_reopen_and_read",
                ),
            )
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(result).encode())

    # Verification reports use the same bounded reader as the shared controller.
    monkeypatch.setattr(
        "recovery.native._bounded_report",
        lambda command, **options: subprocess.run(command, **options),
    )
    monkeypatch.setattr(subprocess, "run", native)
    plan = tmp_path / "plan.json"
    state.plan = rotate.run(command)
    assert state.plan["stores"].keys() == active.keys()
    assert not state.writes
    plan.write_text(json.dumps(state.plan))
    state.approved = [
        *command,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        digest(plan),
    ]
    yield state
    for name, original in primary.items():
        envelope = root / name / "directory.key"
        assert digest(envelope) == original


def test_consensus_rotation_preserves_the_reprocess_issuer(voter, tmp_path):
    import shutil

    jobs = shutil.copytree(
        voter.root / "api-transaction-sessions",
        voter.root / "api-artifact-reprocess-jobs",
    )
    key = jobs / "directory.key"
    key.write_bytes(b"issuer")
    plan = tmp_path / "issuer.json"
    approval = rotate.run(voter.command)
    assert approval["stores"].keys() == voter.active.keys()
    plan.write_text(json.dumps(approval))
    advance = [
        *voter.command,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        digest(plan),
        "--advance",
    ]
    rotate.run(advance)
    assert key.read_bytes() == b"issuer" and len(voter.writes) == 1
    key.unlink()
    with pytest.raises(ValueError):
        rotate.run(advance)
    assert len(voter.writes) == 1


@pytest.mark.parametrize("lost", [False, True])
def test_bounded_resume_checks_every_successor_and_leaves_primaries_alone(voter, lost):
    def inspect():
        observed = rotate.run(voter.approved)
        assert set(observed["pending"]) == voter.active.keys() - set(voter.writes)
        assert set(observed["stores"]) == voter.active.keys()
        for name, row in observed["stores"].items():
            assert row["store_id"] == voter.plan["stores"][name]["store_id"]
            assert row["sha256"] == digest(voter.root / name / "directory.key")
            assert (
                row["wrapping_key_id"]
                == f"{voter.active[name].role}-{int(name in voter.writes)}"
            )

    inspect()
    assert not voter.writes
    voter.lose_reply = lost
    for count in range(1, len(voter.active) + 1):
        if lost and count == 1:
            with pytest.raises(subprocess.TimeoutExpired):
                rotate.run([*voter.approved, "--advance"])
        else:
            rotate.run([*voter.approved, "--advance"])
        inspect()
        assert len(voter.writes) == count
    assert voter.denied == voter.active.keys()
    assert rotate.run([*voter.approved, "--advance"])["pending"] == []
    assert len(voter.writes) == len(voter.active)


@pytest.mark.parametrize(
    "name", [t.path for t in data_directories(4, SCOPE.encode().hex(), ROOT, SHARDS)]
)
def test_missing_envelope_blocks_plan_and_resume(voter, name):
    voter.primary.pop(name, None)
    (voter.root / name / "directory.key").unlink()
    for args in (voter.command, [*voter.approved, "--advance"]):
        with pytest.raises((ValueError, FileNotFoundError)):
            rotate.run(args)
    assert not voter.writes


@pytest.mark.parametrize(
    "fault",
    [
        "approval",
        "root",
        "checkpoint",
        "node",
        "epoch",
        "application",
        "duplicate",
        "incarnation",
        "payload",
        "wal_index",
        "keyring",
        "missing_plan",
    ],
)
def test_invalid_approval_stops_before_rewrap(voter, fault):
    args = list(voter.approved)
    if fault == "approval":
        args[-1] = "00" * 32
    elif fault == "root":
        args[args.index("--root-id") + 1] = "ef" * 16
    elif fault == "checkpoint":
        (voter.root / "root_identity.checkpoint").write_bytes(b"broken")
    elif fault == "node":
        args[args.index("--node") + 1] = "3"
    elif fault == "epoch":
        args[args.index("--shard") + 3] = "1"
    elif fault == "application":
        args[args.index("--shard") + 2] = "93"
    elif fault == "duplicate":
        args.extend(["--shard", "12", "91", "2"])
    elif fault == "incarnation":
        args[args.index("--incarnation") + 1] = "bc" * 16
    elif fault == "payload":
        (voter.root / "data-apply-groups/group-13/payload").write_bytes(b"changed")
    elif fault == "wal_index":
        (voter.root / "group-12/node-4-quepaxa-epoch-2/wal/wal/index").unlink()
    elif fault == "keyring":
        args[args.index("--wal") + 1] = args[args.index("--data") + 1]
    elif fault == "missing_plan":
        args = voter.command
    with pytest.raises((ValueError, FileNotFoundError)):
        rotate.run([*args, "--advance"])
    assert not voter.writes


@pytest.mark.parametrize("when", ["completed", "pending"])
def test_payload_change_after_partial_rotation_blocks_next_write(voter, when):
    rotate.run([*voter.approved, "--advance"])
    (first,) = voter.writes
    store = (
        first
        if when == "completed"
        else next(name for name in voter.active if name != first)
    )
    (voter.root / store / "payload").write_bytes(b"later checkpoint")
    with pytest.raises(ValueError):
        rotate.run([*voter.approved, "--advance"])
    assert voter.writes == [first]


@pytest.mark.parametrize(
    "member",
    [
        "quepaxa-results-prefix.v1",
        "quepaxa-snapshot-download.v1.partial",
        "quepaxa-voter-snapshot.partial",
        "quepaxa-compaction-snapshot.v1",
    ],
)
def test_rotation_rejects_unaccounted_result_or_transfer_before_rewrap(voter, member):
    (voter.root / "group-13/node-4" / member).write_bytes(b"retained")
    with pytest.raises(ValueError, match="QuePaxa"):
        rotate.run(voter.command)
    with pytest.raises(ValueError, match="QuePaxa"):
        rotate.run([*voter.approved, "--advance"])
    assert not voter.writes


def compacted_plan(voter, tmp_path, monkeypatch):
    from test_collect_quepaxa_data_inventory import compact_voter
    from test_verify_retained_backup_keys import history_transfer

    shard = SHARDS[1]
    generation, _ = compact_voter((4, voter.root), shard, b"QWG3")
    old = shard.wal_path(shard.group, 4, shard.epoch)
    name = str((generation / "wal").relative_to(voter.root))
    voter.active[name] = voter.active.pop(old)._replace(path=name)
    (generation / "wal/directory.key").write_bytes(name.encode())
    ring = tmp_path / "transfer.json"
    ring.write_text("{}")
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING", str(ring))
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "ab" * 16)
    transfer = history_transfer()
    transfer["index"] = 17
    for item in transfer["transfer_dependencies"].values():
        item["member"] = item["member"].replace(
            "group-42/index-28", "group-13/index-17"
        )

    def report(command, timeout):
        assert command[2] == "verify-quepaxa-compaction"
        assert command[3] == generation.parent
        return dict(
            version=1,
            application=shard.application,
            group=shard.group,
            epoch=shard.epoch,
            incarnation=SCOPE.encode().hex(),
            id="01" * 16,
            cut_index=20,
            cut_hash="68" * 32,
            snapshot_index=17,
            snapshot_hash="63" * 32,
            transfer=transfer,
        )

    monkeypatch.setattr(rotate, "native_report", report)
    plan = tmp_path / "selected.json"
    document = rotate.run(voter.command)
    assert document["compactions"][name]["quepaxa_transfer"] == transfer
    plan.write_text(json.dumps(document))
    approved = [
        *voter.command,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        digest(plan),
    ]
    voter.plan = document
    voter.approved = approved
    return name, generation


def test_compaction_and_envelopes_share_a_stopped_turn(voter, tmp_path, monkeypatch):
    _, generation = compacted_plan(voter, tmp_path, monkeypatch)
    envelope_bytes = sum(
        (voter.root / name / "directory.key").stat().st_size for name in voter.active
    )
    package = generation / "quepaxa-compaction-snapshot.v1"
    native = rotate.native_report
    seen = []

    def verify(command, timeout):
        assert 0 < timeout <= 10
        assert command[-2:] == ["--max-input-bytes", str(1 << 20)]
        seen.append(command[2])
        return native(command, timeout)

    monkeypatch.setattr(rotate, "native_report", verify)
    command = [*voter.approved, "--advance", "--timeout-seconds", "10", "--max-bytes"]
    with pytest.raises(ValueError, match="rotation exceeds byte limit"):
        rotate.run([*command, str(envelope_bytes + package.stat().st_size - 1)])
    assert not voter.writes and not seen
    rotate.run([*command, str(1 << 20)])
    assert len(voter.writes) == 1 and seen == ["verify-quepaxa-compaction"]


def test_compacted_rotation_pins_transfer_across_steps(voter, tmp_path, monkeypatch):
    name, generation = compacted_plan(voter, tmp_path, monkeypatch)
    approved = voter.approved
    for _ in voter.active:
        rotate.run([*approved, "--advance"])
    assert name in voter.writes and not rotate.run(approved)["pending"]
    (generation / "quepaxa-compaction-snapshot.v1").write_bytes(b"changed")
    with pytest.raises(ValueError):
        rotate.run(approved)


@pytest.mark.parametrize("fault", [None, "changed", "missing", "staged"])
def test_consensus_preserves_frozen_envelopes(voter, tmp_path, fault):
    from recovery.replica_directories import table_owners

    name = "group-13/table-db/frozen-archive-" + "a" * 64
    archive = voter.root / name
    archive.mkdir()
    (archive / "manifest.bin").write_bytes(b"sealed")
    key = archive / "directory.key"
    key.write_bytes(b"historical")
    plan = tmp_path / "history-plan.json"
    approval = rotate.run(voter.command)
    assert approval["retained_primary"] == {
        name: dict(
            owner=table_owners("quepaxa", ROOT, 13, frozen=True)[0], sha256=digest(key)
        )
    }
    plan.write_text(json.dumps(approval))
    advance = [
        *voter.command,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        digest(plan),
        "--advance",
    ]
    if fault == "changed":
        key.write_bytes(b"replacement")
    elif fault == "missing":
        key.unlink()
    elif fault == "staged":
        stage = archive.parent.with_name("table-db.restore-stage-01-02")
        (stage / "change_journal").mkdir(parents=True)
        for store in (stage, stage / "change_journal"):
            (store / "directory.key").write_bytes(b"staged")
    if fault:
        with pytest.raises(ValueError):
            rotate.run(advance)
        assert not voter.writes
    else:
        for _ in voter.active:
            final = rotate.run(advance)
        assert not final["pending"]
        assert final["retained_primary"] == approval["retained_primary"]
        assert key.read_bytes() == b"historical"


@pytest.mark.parametrize("shard", SHARDS)
def test_consensus_excludes_each_live_runtime(voter, shard):
    import fcntl
    from recovery.envelope_rotation import InvalidRotation

    directory = (voter.root / shard.wal_path(shard.group, 4, shard.epoch)).parent
    with (directory / "quepaxa-replica.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for command in (voter.command, voter.approved, voter.approved + ["--advance"]):
            with pytest.raises(InvalidRotation, match="still open"):
                rotate.run(command)
    assert not voter.writes
    assert rotate.run(voter.approved)["pending"]


def test_consensus_lock_replacement_stops_first_write(voter, monkeypatch):
    from recovery import stopped_rotation
    from recovery.envelope_rotation import InvalidRotation

    lock = voter.root / "group-13/node-4/quepaxa-replica.lock"
    verify = stopped_rotation.inspect_rotation

    def replace(*args, **kwargs):
        result = verify(*args, **kwargs)
        lock.rename(voter.root.parent / "displaced.lock")
        lock.touch()
        return result

    monkeypatch.setattr(stopped_rotation, "inspect_rotation", replace)
    with pytest.raises(InvalidRotation, match="lock changed"):
        rotate.run([*voter.approved, "--advance"])
    assert not voter.writes


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "directory"])
def test_invalid_runtime_lock_releases_earlier_shards(voter, kind):
    import fcntl
    from recovery.envelope_rotation import InvalidRotation

    locks = [
        (voter.root / shard.wal_path(shard.group, 4, shard.epoch)).parent
        / "quepaxa-replica.lock"
        for shard in sorted(SHARDS, key=lambda shard: shard.group)
    ]
    assert len(locks) > 1
    target = voter.root.parent / "unrelated"
    target.write_bytes(b"untouched")
    invalid = locks[-1]
    invalid.unlink()
    if kind == "symlink":
        invalid.symlink_to(target)
    elif kind == "hardlink":
        invalid.hardlink_to(target)
    else:
        invalid.mkdir()
    with pytest.raises((OSError, InvalidRotation)):
        rotate.run(voter.approved + ["--advance"])
    assert target.read_bytes() == b"untouched"
    assert not voter.writes
    for path in locks[:-1]:
        with path.open("rb") as prior:
            fcntl.flock(prior, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.parametrize("paired", [False, True])
def test_consensus_frozen_unlogged_pair(voter, paired):
    from test_frozen_inventory import history

    primary, _, _ = history(voter.root / "group-13")
    journal = primary / "change_journal"
    (primary / "wal/index").unlink()
    if paired:
        (journal / "wal/index").unlink()
        approval = rotate.run(voter.command)
        assert approval["retained_wal_controls"] == {
            str(store.relative_to(voter.root)): {
                "unlogged_protection": digest(store / "wal.protection")
            }
            for store in (primary, journal)
        }
    else:
        with pytest.raises(ValueError, match="inconsistent table and journal"):
            rotate.run(voter.command)
    assert not voter.writes


@pytest.mark.parametrize("fault", ["omitted", "changed", "extra"])
def test_consensus_checks_frozen_approval_before_rewrap(voter, fault, tmp_path):
    from test_frozen_inventory import history

    primary, image, _ = history(voter.root / "group-13")
    plan = rotate.run(voter.command)
    controls = plan["retained_wal_controls"]
    journal = str((primary / "change_journal").relative_to(voter.root))
    if fault == "omitted":
        del controls[journal]
    elif fault == "changed":
        controls[journal]["wal_current"] = "f" * 64
    else:
        controls[str(image.relative_to(voter.root))] = controls[journal]
    path = tmp_path / "frozen-plan.json"
    path.write_text(json.dumps(plan))
    with pytest.raises(ValueError, match="changed consensus plan"):
        rotate.run(
            [
                *voter.command,
                "--plan",
                str(path),
                "--expect-plan-sha256",
                digest(path),
                "--advance",
            ]
        )
    assert not voter.writes


def test_lost_consensus_reply_rechecks_inputs_across_directory_sync(voter, monkeypatch):
    import os

    voter.lose_reply = True
    command = [*voter.approved, "--advance"]
    with pytest.raises(subprocess.TimeoutExpired):
        rotate.run(command)
    (first,) = voter.writes
    directory = (voter.root / first).stat()
    sync = os.fsync

    def replace_plan(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), directory):
            path = voter.root.parent / "plan.json"
            path.write_bytes(path.read_bytes() + b" ")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", replace_plan)
        with pytest.raises(ValueError, match="rotation inputs changed"):
            rotate.run(command)
    assert voter.writes == [first]


@pytest.mark.parametrize("phase", ["preflight", "receipt"])
def test_logged_rotation_rechecks_approval_after_mount_scan(voter, monkeypatch, phase):
    from recovery import stopped_rotation

    approval = voter.root.parent / "plan.json"
    approved = approval.read_bytes()
    command = [*voter.approved, "--advance"]
    mount = rotate.consensus_mount_digest
    inspect = stopped_rotation.inspect_rotation
    checked = False

    def observe(*args, **kwargs):
        nonlocal checked
        result = inspect(*args, **kwargs)
        checked = kwargs["after_write"] == (phase == "receipt")
        return result

    def withdraw(*args):
        result = mount(*args)
        if checked:
            approval.write_bytes(approved + b" ")
        return result

    with monkeypatch.context() as fault:
        fault.setattr(stopped_rotation, "inspect_rotation", observe)
        fault.setattr(rotate, "consensus_mount_digest", withdraw)
        with pytest.raises(ValueError, match="rotation inputs changed"):
            rotate.run(command)
    assert len(voter.writes) == (0 if phase == "preflight" else 1)
    with pytest.raises(ValueError, match="unapproved"):
        rotate.run(command)

    approval.write_bytes(approved)
    completed = set(voter.writes)
    assert set(rotate.run(voter.approved)["pending"]) == voter.active.keys() - completed
    rotate.run(command)
    assert len(set(voter.writes)) == len(voter.writes) == len(completed) + 1


def test_stopped_consensus_rejects_budget_before_the_first_writer(voter):
    with pytest.raises(ValueError, match="rotation exceeds byte limit"):
        rotate.run([*voter.approved, "--advance", "--max-bytes", "1"])
    assert not voter.writes
