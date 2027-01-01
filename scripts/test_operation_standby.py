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

"""Private, bounded seed recovery and independently replayed promotion journals."""

import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation
from recovery import operation_standby as standby
from recovery import native as runner, operations


def _sha(value):
    return hashlib.sha256(value).hexdigest()


@pytest.fixture
def scenario(tmp_path, monkeypatch):
    root = tmp_path.resolve()

    def mkdir(path):
        result = root / path
        result.mkdir(parents=True, mode=0o700)
        return result

    def put(path, content):
        path = root / path
        path.touch(mode=0o600)
        path.write_bytes(content)
        return path

    gen = "test-1"
    primary, promoted = "primary-a", "standby-a"
    old = mkdir(f"{primary}/standby/fence.wal")
    new = mkdir(f"{promoted}/standby/fence.wal")
    actual = mkdir(f"retained/generations/{gen}/content")
    remote = mkdir(f"objects/buckets/antfly-ha-seeds/objects/generations/{gen}")
    binary = put("antfly", b"binary")
    key = put("ring", b"role-keyring")
    control = put("control", os.urandom(32))
    scratch = mkdir("scratch")
    state = mkdir("state")
    stage = actual / "standalone-metadata.afe"
    wire = b"encrypted-metadata"
    put(stage, wire)
    topology = dict(
        format_version=5,
        minimum_artifact_journal_reader=65,
        generation=gen,
        auth_enabled=False,
        standalone_metadata=dict(
            path=stage.name, size_bytes=len(wire), sha256=_sha(wire)
        ),
        catalog=dict(
            system_catalog={},
            native_checkpoint=dict(
                size_bytes=len(wire), sha256=list(bytes.fromhex(_sha(wire)))
            ),
        ),
    )
    topology_bytes = json.dumps(topology).encode()
    put(actual / "TOPOLOGY.json", topology_bytes)
    identity = dict(cluster_id=12, shard_id=34, table_id=56, epoch=8, timeline_id=9)
    binding = dict(
        node_id=promoted,
        topology_id="schedule",
        topology_generation=4,
        target_pvc_name="private",
        target_pvc_uid="fixture",
    )
    receipt = dict(
        **identity,
        **binding,
        slot_name="slot-a",
        generation=gen,
        backup_lsn=110,
        checkpoint_lsn=110,
        capture_receipt_sha256=_sha(b"capture"),
        total_bytes=len(wire) + len(topology_bytes),
        files=[
            dict(path=stage.name, sha256=_sha(wire)),
            dict(path="TOPOLOGY.json", sha256=_sha(topology_bytes)),
        ],
    )
    put(remote / "COMPLETE.json", b"AFOBJ001" + json.dumps(receipt).encode())
    logical = put("approved.json", json.dumps(receipt).encode())
    put(remote / "mirror", wire)
    fence = dict(
        promoted_node_id=promoted,
        old_primary_id=primary,
        identity=dict(identity, timeline_id=10, epoch=9),
        parent_epoch=8,
        parent_timeline_id=9,
        new_epoch=9,
        new_timeline_id=10,
        generation=1,
        required_lsn=120,
        observed_lsn=120,
        forced=False,
        token="fixture-token",
    )
    for directory in (old, new):
        put(directory / "log", json.dumps(fence).encode())
    plan = dict(
        operation="recover",
        backend="hot_standby",
        version=1,
        operation_id=os.urandom(16).hex(),
        limits=dict(
            max_rows=1, concurrency=1, max_bytes=2**20, memory_bytes=64 * 1024**2
        ),
        spec=dict(
            antfly=str(binary),
            antfly_sha256=_sha(binary.read_bytes()),
            metadata_keyring=str(key),
            generation=gen,
            old_primary_id=primary,
            slot_name="slot-a",
            checkpoint_lsn=110,
            acknowledged_lsn=120,
            former_fence=str(old),
            promoted_fence=str(new),
            identity=identity,
            binding=binding,
            object_store=str(root / "objects"),
            retained=str(root / "retained"),
            scratch=str(scratch),
            capture_receipt_sha256=receipt["capture_receipt_sha256"],
            archive_receipt=str(logical),
            archive_receipt_sha256=_sha(logical.read_bytes()),
            total_bytes=receipt["total_bytes"],
            topology_sha256=_sha(topology_bytes),
            metadata_sha256=_sha(wire),
            fence_sha256=operations.digest(fence),
        ),
    )
    commands = []

    def native(
        argv,
        *,
        stdin,
        stdout,
        stderr,
        check,
        cwd,
        env,
        timeout,
        memory_bytes,
        deadline,
        read_check,
    ):
        executable, owner, *args = argv
        assert executable == str(binary) and check and timeout > 0
        assert (
            stdout == standby.subprocess.PIPE and stderr == standby.subprocess.DEVNULL
        )
        assert memory_bytes == plan["limits"]["memory_bytes"]
        read_check()
        assert Path(cwd).parent == scratch
        assert "ANTFLY_STANDBY_ADMIN_URL" not in env
        commands.append(args)
        if owner == "standby" and args[0] == "--fence-wal":
            path = Path(args[1])
            assert path.is_relative_to(cwd) and args[-2:] == ["fence", "current"]
            result = dict(
                schema_version=1,
                held=True,
                receipt=json.loads((path / "log").read_bytes()),
            )
            (path / "log").write_bytes(b"open rolled only a private WAL")
        elif owner == "storage":
            assert args[0] == "verify-metadata-seed" and args[2] == gen
            dependency = dict(
                version=1,
                revision=1,
                key_reference="metadata",
                key_version=None,
                cipher="aes256-gcm",
                scope="antfly/standby/metadata-seed/v1",
                role="backup_stream",
                recovery="restore_and_read",
                member=_sha(gen.encode()),
            )
            result = dict(
                format="metadata_seed",
                generation=gen,
                metadata_validated=True,
                checkpoint_sha256=_sha(b"checkpoint"),
                manifest_bytes=8,
                payload_bytes=11,
                sha256=_sha(Path(args[1]).read_bytes()),
                size_bytes=len(wire),
                key_dependency=dependency,
                wrapping_key_id="metadata",
                envelope_cipher="aes256-gcm",
            )
        else:
            assert owner == "standby" and args[0] == "artifact"
            target = Path(args[args.index("--staging-root") + 1])
            assert (
                target.parent == cwd
                and args[args.index("--minimum-checkpoint-lsn") + 1] == "110"
            )
            if args[1] == "restore":
                assert args[args.index("--location") + 1] == (root / "objects").as_uri()
                target.mkdir()
                put(target / stage.name, (remote / "mirror").read_bytes())
                put(target / "TOPOLOGY.json", topology_bytes)
                put(
                    target / ".antfly-ha-seed-receipt.json",
                    (remote / "COMPLETE.json").read_bytes()[8:],
                )
                result = receipt
            else:
                assert args[1] == "verify" and target.exists()
                result = dict(verified=True)
        return standby.subprocess.CompletedProcess(
            argv, 0, stdout=json.dumps(result).encode()
        )

    bounded = runner._bounded_report
    monkeypatch.setattr(runner, "_bounded_report", native)
    monkeypatch.setenv("ANTFLY_STANDBY_ADMIN_URL", "unrelated")

    def run(action="advance", turns=1):
        filename = put("plan", json.dumps(plan).encode())
        return encryption_operation.run(
            [
                action,
                "--plan",
                str(filename),
                "--controller-secret-file",
                str(control),
                "--state-dir",
                str(state),
                "--max-turns",
                str(turns),
            ]
        )

    return SimpleNamespace(
        run=run,
        bounded=bounded,
        plan=plan,
        fields=plan["spec"],
        commands=commands,
        old=old,
        new=new,
        stage=stage,
        receipt=receipt,
        remote=remote,
        scratch=scratch,
        fence=fence,
        key=key,
    )


def test_archive_recovery_replays_both_fences_each_turn(scenario):
    assert scenario.run("plan")["phase"] == "plan"
    assert scenario.commands == []
    assert scenario.run()["phase"] == "prepare"
    assert scenario.run("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        scenario.run()
    scenario.run("resume")
    complete = scenario.run(turns=10)
    assert scenario.run() == complete
    assert complete["phase"] == "complete"
    assert complete["evidence"]["publish"]["activated"] is False
    assert complete["evidence"]["verify"]["checkpoint_sha256"] == _sha(b"checkpoint")
    assert (
        complete["evidence"]["verify"]["topology_sha256"]
        == scenario.fields["topology_sha256"]
    )
    assert (
        complete["evidence"]["verify"]["key_dependency"]["key_reference"] == "metadata"
    )
    assert complete["evidence"]["retire"] == dict(
        copies=2, retained=True, key_retirement_authorized=False
    )
    assert "fixture-token" not in json.dumps(complete)
    assert len([c for c in scenario.commands if c[0] == "--fence-wal"]) == 12
    assert not list(scenario.scratch.iterdir())
    for path in (scenario.old, scenario.new):
        assert json.loads((path / "log").read_bytes()) == scenario.fence


@pytest.mark.parametrize(
    "phase", ["prepare", "execute", "verify", "publish", "retire", "complete"]
)
def test_retry_lost_turn_under_fresh_promotion_observation(
    scenario, phase, monkeypatch
):
    class LostReply(BaseException):
        pass

    original = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("phase") == phase:
            raise LostReply
        return original(cursor, **fields)

    with monkeypatch.context() as m:
        m.setattr(operations.Cursor, "save", lose)
        with pytest.raises(LostReply):
            scenario.run(turns=6)
    assert scenario.run("status")["claimed"]
    observed = len(scenario.commands)
    done = scenario.run(turns=6)
    assert done["finished"] and done["phase"] == "complete"
    assert [x[0] for x in scenario.commands[observed : observed + 2]] == [
        "--fence-wal"
    ] * 2
    assert not list(scenario.scratch.iterdir())


@pytest.mark.parametrize("turns", [1, 2, 3, 4])
def test_cancel_before_publish_preserves_both_authorities(scenario, turns):
    scenario.run(turns=turns)
    cancelled = scenario.run("cancel")
    assert cancelled["phase"] == "cancelled" and cancelled["finished"]
    assert cancelled["evidence"] == dict(cancel=dict(retained=True, activated=False))
    assert scenario.stage.read_bytes() == (scenario.remote / "mirror").read_bytes()
    assert scenario.run("cancel") == cancelled
    assert not list(scenario.scratch.iterdir())


@pytest.mark.parametrize(
    "diff",
    [
        {"forced": True},
        {"required_lsn": 119},
        {"observed_lsn": 121},
        {"parent_timeline_id": 6},
        {"old_primary_id": "primary-b"},
        {"promoted_node_id": "standby-b"},
        {"generation": True},
        {"parent_epoch": 1},
        {"new_timeline_id": 9},
        {"new_epoch": 5},
        {"token": ""},
        {
            "identity": dict(
                cluster_id=12, shard_id=34, table_id=57, epoch=9, timeline_id=10
            )
        },
    ],
)
def test_even_agreement_cannot_waive_cold_fence_requirements(scenario, diff):
    receipt = scenario.fence | diff
    scenario.fields["fence_sha256"] = operations.digest(receipt)
    for root in (scenario.old, scenario.new):
        (root / "log").write_text(json.dumps(receipt))
    with pytest.raises(operations.OperationFailed):
        scenario.run()
    assert all(cmd[0] == "--fence-wal" for cmd in scenario.commands)
    assert not list(scenario.scratch.iterdir())


@pytest.mark.parametrize("role", ["old", "new"])
def test_one_stale_or_changed_fence_blocks_publication(scenario, role):
    assert scenario.run(turns=4)["phase"] == "publish"
    path = getattr(scenario, role) / "log"
    path.write_text(json.dumps(scenario.fence | dict(token="changed-promotion")))
    with pytest.raises(operations.OperationFailed) as failure:
        scenario.run()
    assert "publish" not in failure.value.report["evidence"]
    assert "changed-promotion" not in json.dumps(failure.value.report)


@pytest.mark.parametrize("change", ["object", "retained", "fence", "key", "executable"])
def test_standby_inputs_may_not_change_after_execute(scenario, change):
    assert scenario.run(turns=3)["phase"] == "verify"
    path = {
        "object": scenario.remote / "mirror",
        "retained": scenario.stage,
        "fence": scenario.old / "log",
        "key": scenario.key,
        "executable": Path(scenario.fields["antfly"]),
    }[change]
    replacement = path.with_suffix(".new")
    replacement.write_bytes(path.read_bytes() if change == "fence" else b"changed")
    replacement.chmod(0o600)
    replacement.replace(path)
    with pytest.raises(operations.OperationFailed):
        scenario.run()


@pytest.mark.parametrize(
    "change",
    [
        "binding",
        "receipt",
        "payload",
        "topology",
        "alias",
        "symlink",
        "memory",
        "bytes",
    ],
)
def test_omit_or_replace_archive_does_not_credit_recovery(scenario, change):
    if change == "binding":
        scenario.fields["binding"] = dict(
            scenario.fields["binding"], target_pvc_uid="other-pvc"
        )
    elif change == "receipt":
        (scenario.remote / "COMPLETE.json").write_text("{}")
    elif change == "payload":
        (scenario.remote / "mirror").write_bytes(b"unrelated")
    elif change == "topology":
        scenario.fields["topology_sha256"] = _sha(b"unrelated")
    elif change in ("alias", "symlink"):
        path = scenario.remote / "mirror"
        path.unlink()
        if change == "alias":
            path.hardlink_to(scenario.stage)
        else:
            path.symlink_to(scenario.stage)
    else:
        if change == "memory":
            scenario.plan["limits"]["memory_bytes"] = 4 * 1024**2
        else:
            scenario.plan["limits"]["max_bytes"] = scenario.fields["total_bytes"] - 1
        for action in ("plan", "advance"):
            with pytest.raises(ValueError, match="standby"):
                scenario.run(action)
        assert not scenario.commands and not list(scenario.scratch.iterdir())
        return
    with pytest.raises(operations.OperationFailed) as failure:
        scenario.run(turns=6)
    assert "publish" not in failure.value.report["evidence"]
    assert not list(scenario.scratch.iterdir())


@pytest.mark.parametrize(
    "name",
    [
        "slot_name",
        "generation",
        "metadata_sha256",
        "checkpoint_lsn",
        "acknowledged_lsn",
        "identity",
        "object_store",
        "former_fence",
        "promoted_fence",
    ],
)
def test_plan_requires_complete_role_and_seed_bindings(scenario, name):
    del scenario.fields[name]
    with pytest.raises(ValueError):
        scenario.run("plan")
    assert scenario.commands == []


def test_scratch_and_sources_cannot_alias(scenario):
    scenario.fields["scratch"] = str(scenario.remote)
    with pytest.raises(ValueError, match="overlapping"):
        scenario.run("plan")


@pytest.mark.parametrize("operation", ["restore", "migrate"])
def test_promoted_archive_cannot_authorize_preseed_restore(scenario, operation):
    scenario.plan["operation"] = operation
    with pytest.raises(ValueError, match="invalid replicated restore plan"):
        scenario.run("plan")
    assert not scenario.commands


@pytest.mark.parametrize("change", ["missing", "file_digest", "different_checkpoint"])
def test_recovered_metadata_seed_requires_the_same_logical_checkpoint(
    scenario, monkeypatch, change
):
    assert scenario.run(turns=2)["phase"] == "execute"
    original = runner._bounded_report

    def revised(command, **options):
        result = original(command, **options)
        if command[1:3] == ["storage", "verify-metadata-seed"]:
            report = json.loads(result.stdout)
            if change == "missing":
                del report["checkpoint_sha256"]
            elif change == "file_digest":
                report["checkpoint_sha256"] = report["sha256"]
            else:
                report["checkpoint_sha256"] = _sha(b"other checkpoint")
            result.stdout = json.dumps(report).encode()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(runner, "_bounded_report", revised)
        with pytest.raises(operations.OperationFailed) as failure:
            scenario.run()
        assert failure.value.report["phase"] == "execute"
    assert not list(scenario.scratch.iterdir())
    assert scenario.run(turns=4)["phase"] == "complete"


def test_timeout_during_materialization_can_retry(scenario, monkeypatch):
    original = runner._bounded_report

    def fail(command, **options):
        if command[1:4] == ["standby", "artifact", "restore"]:
            scratch = options["cwd"]
            (scratch / "recovered").mkdir()
            (scratch / "recovered" / "partial").write_bytes(b"private")
            raise standby.subprocess.TimeoutExpired(command, options["timeout"])
        return original(command, **options)

    with monkeypatch.context() as m:
        m.setattr(runner, "_bounded_report", fail)
        with pytest.raises(operations.OperationFailed) as error:
            scenario.run(turns=6)
        assert error.value.report["claimed"]
        assert error.value.report["error"] == "deadline"
        assert error.value.report["phase"] == "execute"
    assert not list(scenario.scratch.iterdir())
    assert scenario.run(turns=4)["phase"] == "complete"


@pytest.mark.parametrize("action", ["advance", "cancel"])
def test_retry_reconciles_private_stage_left_by_process_exit(scenario, action):
    assert scenario.run(turns=2)["phase"] == "execute"
    residue = scenario.scratch / (scenario.plan["operation_id"] + "-aborted")
    residue.mkdir(mode=0o700)
    partial = residue / "partial"
    payload = b"interrupted transfer"
    partial.write_bytes(payload)
    final = scenario.run(action, turns=4 if action == "advance" else 1)
    evidence = final["evidence"]["retire" if action == "advance" else "cancel"]
    observed = evidence["interrupted_scratch"]
    assert observed["directories"] == observed["files"] == 1
    assert observed["bytes"] == len(payload)
    assert observed["retirement_blocked"] is True
    assert len(observed["inventory_sha256"]) == 64
    assert partial.read_bytes() == payload


def test_different_worker_in_same_scratch_blocks_recovery(scenario):
    other = scenario.scratch / "different-operation"
    other.mkdir(mode=0o700)
    with pytest.raises(operations.OperationFailed):
        scenario.run(turns=1)
    assert scenario.commands == [] and other.is_dir()


def test_occupied_mount_is_not_shared_by_competing_workers(scenario):
    occupied = os.open(scenario.scratch, os.O_DIRECTORY | os.O_RDONLY)
    try:
        standby.fcntl.flock(occupied, standby.fcntl.LOCK_EX | standby.fcntl.LOCK_NB)
        with pytest.raises(operations.OperationFailed) as failure:
            scenario.run(turns=1)
        assert failure.value.report["error"] == "busy"
        assert not scenario.commands
    finally:
        os.close(occupied)
    assert scenario.run(turns=6)["finished"]


def test_replaced_empty_scratch_after_execution_blocks_publication(scenario):
    assert scenario.run(turns=3)["phase"] == "verify"
    scenario.scratch.replace(scenario.scratch.with_suffix(".old"))
    scenario.scratch.mkdir(mode=0o700)
    with pytest.raises(operations.OperationFailed):
        scenario.run(turns=3)


def test_oversized_native_receipt_stops_before_decoding(scenario, monkeypatch):
    def large(argv, **kwargs):
        # The isolated worker deliberately has no LD_LIBRARY_PATH. Use
        # a system writer so a relocatable Python need not start in it.
        return scenario.bounded(
            ["dd", "if=/dev/zero", "bs=65536", "count=80"], **kwargs
        )

    monkeypatch.setattr(runner, "_bounded_report", large)
    with pytest.raises(operations.OperationFailed) as error:
        scenario.run()
    assert error.value.report["error"] == "rejected"
    assert isinstance(error.value.__cause__, ValueError)
    assert str(error.value.__cause__) == "native report exceeds memory budget"
    assert not list(scenario.scratch.iterdir())


def test_correct_logical_receipt_required_after_physical_restore(scenario):
    # Independently approved logical capture is identical JSON but not the
    # exact bytes that were restored from the retained object.
    original = scenario.remote / "COMPLETE.json"
    original.write_bytes(original.read_bytes() + b"\n")
    assert scenario.run(turns=2)["phase"] == "execute"
    with pytest.raises(operations.OperationFailed):
        scenario.run()
