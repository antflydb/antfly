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

"""Two local HA roles with a mocked native boundary and real private cursors."""

import hashlib
import json
import os
import subprocess
import sys
import time
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest
import encryption_operation
from recovery import operations, operation_standby_rewrap as standby
from test_standby_inventory import stopped_store

IDENTITY = dict(cluster_id=3, table_id=2, shard_id=8, timeline_id=4, epoch=6)
EMPTY = dict(schema_version=1, held=False, receipt=None)
BINARY = str(Path(sys.executable).resolve(strict=True))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def envelope(path):
    identity, key = path.read_text().split("/")
    return dict(
        format="directory_key",
        store_id=identity,
        index_format="primary",
        envelope_cipher="aes256-gcm",
        required_wal_cipher="aes256-gcm",
        wrapping_key_id=key,
        sha256=sha(path),
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member=standby.OWNER,
            revision=1,
            key_reference=key,
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )


class Node:
    def __init__(self, root, role, index):
        self.binary = BINARY
        self.role = role
        self.node_id = role + "-a"
        self.node_root = root / self.node_id
        self.ha_root = self.node_root / "standby"
        self.slot_name = "standby-a"
        self.url = f"http://127.0.0.1:{index}"
        self.__dict__.update(IDENTITY)
        launch = [
            BINARY,
            "standalone",
            "--data-dir",
            str(self.node_root),
            "--replica-root-dir",
            str(self.node_root / "replicas"),
            "--replica-catalog-path",
            str(self.node_root / "catalog.txt"),
            "--hot-standby-seed-capture-root",
            str(self.ha_root / "captures"),
            "--hot-standby-fence-wal",
            str(self.ha_root / "fence.wal"),
            "--hot-standby-cluster-id",
            "3",
            "--hot-standby-shard-id",
            "8",
            "--hot-standby-table-id",
            "2",
            "--hot-standby-timeline-id",
            "4",
            "--hot-standby-epoch",
            "6",
        ]
        if role == "primary":
            launch.extend(
                [
                    "--hot-standby-primary-log",
                    str(self.ha_root / "primary.wal"),
                    "--hot-standby-primary-slots",
                    str(self.ha_root / "slots"),
                    "--hot-standby-primary-node-id",
                    self.node_id,
                    "--hot-standby-sync-mode",
                    "remote_apply",
                    "--hot-standby-sync-selection",
                    "first",
                    "--hot-standby-sync-required",
                    "1",
                    "--hot-standby-sync-standby",
                    "standby-a",
                    "--hot-standby-sync-failure",
                    "block",
                ]
            )
        else:
            launch.extend(
                [
                    "--hot-standby-log",
                    str(self.ha_root / "log.wal"),
                    "--hot-standby-progress",
                    str(self.ha_root / "progress.wal"),
                    "--hot-standby-node-id",
                    self.node_id,
                    "--hot-standby-upstream-url",
                    "http://127.0.0.1:1",
                    "--hot-standby-slot",
                    "standby-a",
                ]
            )
        for name in (*standby._LOGS[role], "fence.wal"):
            journal = self.ha_root / name
            journal.mkdir(parents=True)
            (journal / "payload").write_bytes(b"no promotion")
        if role == "standby":
            target = self.node_root / "standby-generations"
            active = dict(
                generation="seed-a",
                slot_name=self.slot_name,
                timeline_id=4,
                epoch=6,
                topology_id="cluster",
                topology_generation=1,
                target_pvc_name="storage",
                target_pvc_uid="uid",
                capture_receipt_sha256="11" * 32,
                materialized_receipt_sha256="22" * 32,
                materialized_aggregate_sha256="33" * 32,
                target_local_node_id=1,
                target_replica_id=1,
            )
            relative = "live-generations/seed-a"
            live = target / relative
            self.store = stopped_store(live)
            launch.extend(
                [
                    "--replica-root-dir",
                    str(live / "data/replicas"),
                    "--replica-catalog-path",
                    str(live / "data/catalog.txt"),
                ]
            )
            self.pointer = target / "ACTIVE.json"
            self.pointer.write_text(
                json.dumps(
                    dict(
                        IDENTITY,
                        **active,
                        format_version=2,
                        generation_path=relative,
                        node_id=self.node_id,
                    )
                )
            )
            (self.node_root / "metadata").symlink_to(
                live / "metadata", target_is_directory=True
            )
            for name, value in dict(active, target_root=target).items():
                launch.extend(
                    ["--hot-standby-startup-" + name.replace("_", "-"), str(value)]
                )
        else:
            self.store = stopped_store(self.node_root)
        self.command = launch
        self.start(index)
        self.key = self.store / "directory.key"
        self.key.write_text(f"{index:032x}/old")
        self.fence = deepcopy(EMPTY)
        base = dict(role=role, node_id=self.node_id, identity=deepcopy(IDENTITY))
        self.slot = dict(
            name=self.slot_name,
            active=True,
            reseed_required=False,
            timeline_id=4,
            applied_lsn=11,
            received_lsn=11,
        )
        if role == "primary":
            self.status = dict(base, current_lsn=11, slots=[self.slot])
        else:
            self.status = dict(
                base,
                received_lsn=11,
                applied_lsn=11,
                last_success_ns=723,
                last_error=None,
            )

    def start(self, pid=17):
        self.proc = SimpleNamespace(
            pid=pid, poll=lambda: None, args=self.command.copy()
        )

    def admin_get(self, path, **kwargs):
        if path == "/fence/current":
            return deepcopy(self.fence)
        assert path == ("/primary/status" if self.role == "primary" else "/status")
        return dict(schema_version=1, snapshot=deepcopy(self.status))


@pytest.fixture(params=["primary", "standby"])
def operation(request, tmp_path, monkeypatch):
    root = tmp_path.resolve()
    cluster = SimpleNamespace(
        primary=Node(root, "primary", 1),
        standby=Node(root, "standby", 2),
        seed_identity=lambda: deepcopy(IDENTITY),
    )
    node = getattr(cluster, request.param)
    peer = getattr(cluster, standby._ROLES[request.param])
    house = root / "controller"
    house.mkdir(mode=0o700)
    observer, state, scratch = (house / n for n in ("observer", "state", "scratch"))
    for directory in (observer, state, scratch):
        directory.mkdir(mode=0o700)
    secret, operator = house / "observation.key", house / "operator.key"
    for key in (secret, operator):
        key.touch(mode=0o600)
        key.write_bytes(os.urandom(32))
    rings = {}
    for role, name in (
        ("current", "old"),
        ("successor", node.node_id),
        ("counterpart", peer.node_id),
    ):
        path = house / name
        path.touch(mode=0o600)
        path.write_text(
            json.dumps(
                dict(active=name, keys=[dict(id=name, key=os.urandom(32).hex())])
            )
        )
        rings[role] = path
    if request.param == "primary":
        # The standby rotates first. The primary must verify its successor
        # using the independent peer ring before writing the second envelope.
        peer.key.write_text(peer.key.read_text().replace("/old", "/" + peer.node_id))
    before = standby.capture_roles(cluster)
    spec = dict(
        root=str(root),
        role=node.role,
        antfly=BINARY,
        antfly_sha256=sha(Path(BINARY)),
        observer_dir=str(observer),
        observer_secret=str(secret),
        observer_sha256=sha(secret),
        scratch=str(scratch),
        before=before,
        predecessor=envelope(node.key),
        peer_receipt=envelope(peer.key),
        **{name: str(path) for name, path in rings.items()},
        **{name + "_sha256": sha(path) for name, path in rings.items()},
    )
    plan = dict(
        version=1,
        backend="hot_standby",
        operation="rewrap",
        operation_id="ab" * 16,
        limits=dict(
            max_rows=1, max_bytes=1 << 20, memory_bytes=16 << 20, concurrency=1
        ),
        spec=spec,
    )
    source = house / "plan.json"
    source.write_text(json.dumps(plan))
    args = [
        "--plan",
        str(source),
        "--state-dir",
        str(state),
        "--controller-secret-file",
        str(operator),
    ]
    checkpoint = state / (plan["operation_id"] + ".json")
    node.proc = None
    written = []
    calls = []

    def native(command, *, stdout, stderr, timeout, **kwargs):
        assert (
            command[0] == BINARY
            and timeout > 0
            and kwargs.get("stdin") is subprocess.DEVNULL
        )
        assert "ANTFLY_STANDALONE_METADATA_KEYRING" not in kwargs["env"]
        assert node.proc is None
        calls.append(command[2])
        code = 0
        diagnostic = b""
        if command[1] == "standby":
            source = Path(command[3])
            assert source.is_relative_to(scratch)
            content = source / "payload"
            row = dict(
                EMPTY, held=content.exists() and content.read_bytes() != b"no promotion"
            )
            content.write_bytes(b"opened private copy")
        elif command[2] == "rewrap-directory-primary":
            assert stdout == stderr == subprocess.DEVNULL
            store, owner, old, new = command[3:]
            assert Path(store) == node.store and owner == standby.OWNER
            assert Path(old) == rings["current"] and Path(new) == rings["successor"]
            assert envelope(node.key)["wrapping_key_id"] == "old"
            replacement = node.key.with_suffix(".tmp")
            replacement.write_text(
                node.key.read_text().replace("/old", "/" + node.node_id)
            )
            replacement.replace(node.key)
            written.append(node.store)
            (node.store / "writer.lock").touch()
            row = None
        elif command[2] == "verify-directory-key":
            path, owner, ring = command[3:]
            assert Path(path) in (node.key, peer.key) and owner == standby.OWNER
            row = envelope(Path(path))
            if Path(ring).name != row["wrapping_key_id"]:
                code = 1
                assert stderr == subprocess.PIPE
                diagnostic = b"antfly storage: key (error.Unavailable)\n"
                row = None
        else:
            assert command[2] == "verify-directory-manifest"
            path, key, owner, ring, kind, mid, seq = command[3:]
            assert (
                Path(key) == node.key and owner == standby.OWNER and mid == seq == "0"
            )
            assert envelope(node.key)["wrapping_key_id"] == Path(ring).name
            row = dict(
                format="directory_manifest_artifact",
                kind=kind,
                sha256=sha(Path(path)),
                envelope_sha256=sha(node.key),
                manifest_id=0,
                sequence=0,
                aes256_gcm_frames=0,
            )
        if row is not None:
            assert stdout == subprocess.PIPE
        return subprocess.CompletedProcess(
            command,
            code,
            json.dumps(row).encode() if row is not None else b"",
            diagnostic,
        )

    def bounded(command, **options):
        assert options["memory_bytes"] == plan["limits"]["memory_bytes"]
        assert callable(options["read_check"])
        return subprocess.run(command, **options)

    monkeypatch.setattr("recovery.native._bounded_report", bounded)
    monkeypatch.setattr(standby.subprocess, "run", native)

    def observe(challenge):
        return [
            standby.digest(challenge),
            standby.capture_roles(
                cluster, offline=None if challenge["phase"] == "retire" else node.role
            ),
        ]

    def run(action="advance", callback=observe, **kwargs):
        return operations.run(
            plan,
            checkpoint,
            operator_secret=operator.read_bytes(),
            adapter=standby.StandbyRewrapAdapter(spec, observe=callback),
            action=action,
            **kwargs,
        )

    return SimpleNamespace(
        cluster=cluster,
        node=node,
        peer=peer,
        rings=rings,
        before=before,
        spec=spec,
        plan=plan,
        args=args,
        checkpoint=checkpoint,
        scratch=scratch,
        written=written,
        calls=calls,
        native=native,
        observe=observe,
        run=run,
    )


def publish(op):
    for phase in ("prepare", "execute", "verify", "publish", "retire"):
        result = op.run()
        assert result["phase"] == phase
    assert not result["finished"]
    assert result["evidence"]["publish"] == result["evidence"]["verify"]
    return result


def test_rotates_only_stopped_role_and_rejoins_same_timeline(operation):
    op = operation
    peer = op.peer.key.read_bytes()
    result = publish(op)
    assert op.written == [op.node.store] and op.peer.key.read_bytes() == peer
    receipt = result["evidence"]["publish"]
    assert receipt["acknowledged_lsn"] == 11 and receipt["requires_cold_rejoin"]
    assert receipt["counterpart_rejected"] and receipt["envelope_sha256"] == sha(
        op.node.key
    )
    assert receipt["independent_role_keys"] and not receipt["promotion_fence_held"]
    assert receipt["peer_on_successor"] is (op.node.role == "primary")
    assert (receipt["timeline_id"], receipt["epoch"]) == (4, 6)
    assert receipt["peer_store_id"] == op.spec["peer_receipt"]["store_id"]
    with pytest.raises(operations.OperationFailed):
        op.run()
    calls = len(op.calls)
    op.node.start()
    done = op.run()
    assert done["phase"] == "complete" and done == op.run("status")
    assert len(op.calls) == calls
    recovery = done["evidence"]["retire"]
    assert recovery["requires_fleet_reconciliation"] and not recovery["keys_destroyed"]
    assert not recovery["requires_cold_rejoin"] and len(recovery["rejoin_sha256"]) == 64
    assert (op.node.ha_root / "fence.wal/payload").read_bytes() == b"no promotion"
    assert not list(op.scratch.iterdir())


def test_cli_cross_process_resume_and_restart_barrier(operation):
    op = operation

    def step(action, *args):
        return encryption_operation.run([action, *op.args, *args])

    with standby.serve_standby_observer(op.cluster, op.plan):
        preview = step("plan")
        assert preview["plan"]["estimated"]["files"] == 1
        prepared = step("advance", "--max-turns", "2")
        assert prepared["phase"] == "execute"
        paused = step("pause", "--if-match", prepared["checkpoint_sha256"])
        assert paused == step("status") and paused["paused"]
        resumed = step("resume", "--if-match", paused["checkpoint_sha256"])
        published = step(
            "advance", "--max-turns", "6", "--if-match", resumed["checkpoint_sha256"]
        )
        assert published["phase"] == "retire"
        with pytest.raises(ValueError, match="publication"):
            step("cancel")
    op.node.start()
    with standby.serve_standby_observer(op.cluster, op.plan):
        verified = step("advance", "--if-match", published["checkpoint_sha256"])
    assert (
        verified["finished"]
        and verified["evidence"]["publish"] == published["evidence"]["publish"]
    )


def execute(op):
    assert op.run()["phase"] == "prepare"
    assert op.run()["phase"] == "execute"
    assert not op.written


@pytest.mark.parametrize(
    "changed",
    [
        "original_live",
        "peer_down",
        "peer_restarted",
        "peer_fenced",
        "offline_fenced",
        "slot_or_replay",
        "timeline",
        "wrong_member",
        "wrong_envelope",
        "peer_envelope",
        "wal_marker",
        "ack_journal",
        "metadata_payload",
        "launch",
        "activation_pointer",
        "activation_path",
    ],
)
def test_changed_inputs_stop_before_writer(operation, changed):
    op = operation
    execute(op)
    node, peer = op.node, op.peer
    if changed == "original_live":
        node.start()
    elif changed == "peer_down":
        peer.proc = None
    elif changed == "peer_restarted":
        peer.start(555)
    elif changed == "peer_fenced":
        peer.fence.update(held=True)
    elif changed == "offline_fenced":
        (node.ha_root / "fence.wal/payload").write_bytes(b"held")
    elif changed == "slot_or_replay":
        if peer.role == "primary":
            peer.slot["active"] = False
        else:
            peer.status["applied_lsn"] -= 1
    elif changed == "timeline":
        peer.status["identity"]["timeline_id"] += 1
    elif changed == "wrong_member":
        peer.status["node_id"] = "substituted"
    elif changed == "wrong_envelope":
        node.key.write_text("42" * 16 + "/old")
    elif changed == "peer_envelope":
        peer.key.write_text("43" * 16 + "/old")
    elif changed == "wal_marker":
        (node.store / "wal.protection").write_bytes(b"x" * 64)
    elif changed == "ack_journal":
        (node.ha_root / standby._LOGS[node.role][-1] / "payload").write_bytes(
            b"changed"
        )
    elif changed == "metadata_payload":
        (node.store / "new.sst").write_bytes(b"new")
    elif changed == "launch":
        peer.proc.args.extend(["--hot-standby-sync-standby", "other"])
    elif changed == "activation_pointer":
        p = op.cluster.standby.pointer
        p.write_bytes(p.read_bytes() + b"\n")
    elif changed == "activation_path":
        member = op.cluster.standby
        directory = member.node_root / "metadata"
        directory.unlink()
        directory.symlink_to(
            op.cluster.primary.node_root / "metadata", target_is_directory=True
        )
    with pytest.raises((ValueError, operations.OperationFailed)):
        op.run()
    assert not op.written


@pytest.mark.parametrize(
    "changed",
    [
        "same_process",
        "peer_changed",
        "fenced",
        "not_reconnected",
        "stale",
        "rollback",
        "new_ack_policy",
        "reseed",
        "bad_slot",
        "activation",
        "upstream",
        "wrong_successor",
        "receipt",
    ],
)
def test_rejoin_requires_matching_authority_and_acknowledgement(operation, changed):
    op = operation
    result = publish(op)
    node, peer = op.node, op.peer
    node.start()
    primary, standby_node = op.cluster.primary, op.cluster.standby
    if changed == "same_process":
        node.start(op.before[node.role]["pid"])
    elif changed == "peer_changed":
        peer.start(101)
    elif changed == "fenced":
        node.fence.update(held=True)
    elif changed == "not_reconnected":
        standby_node.status["last_error"] = "offline"
    elif changed == "stale":
        standby_node.status.update(received_lsn=10, applied_lsn=10)
    elif changed == "rollback":
        primary.status["current_lsn"] = 9
        primary.slot.update(received_lsn=9, applied_lsn=9)
    elif changed == "new_ack_policy":
        primary.proc.args.extend(["--hot-standby-sync-standby", "standby-b"])
    elif changed == "reseed":
        primary.slot["reseed_required"] = True
    elif changed == "bad_slot":
        primary.slot["name"] = "another"
    elif changed == "activation":
        args = standby_node.proc.args
        args[args.index("--hot-standby-startup-target-pvc-uid") + 1] = "other"
    elif changed == "upstream":
        args = standby_node.proc.args
        args[args.index("--hot-standby-upstream-url") + 1] = "other"
    elif changed == "wrong_successor":
        node.key.write_bytes(b"replaced")
    elif changed == "receipt":
        raw = json.loads(op.checkpoint.read_bytes())
        raw["state"]["evidence"]["publish"]["acknowledged_lsn"] += 1
        op.checkpoint.write_text(json.dumps(raw))
    with pytest.raises((ValueError, operations.OperationFailed)):
        op.run()
    assert op.written == [node.store]
    if changed != "receipt":
        status = op.run("status")
        assert not status["finished"] and status["evidence"] == result["evidence"]


@pytest.mark.parametrize("turns", [0, 2, 3, 4])
def test_cancel_reconciles_only_the_already_written_envelope(operation, turns):
    op = operation
    for _ in range(turns):
        op.run()
    result = op.run("cancel")
    assert result["phase"] == "cancelled" and result == op.run("cancel")
    evidence = result["evidence"]["cancel"]
    assert evidence["retain_all_keyrings"] and not evidence["keys_destroyed"]
    assert evidence["files"] == len(op.written) == int(turns >= 3)
    assert all(path.exists() for path in op.rings.values())


@pytest.mark.parametrize("action", ["advance", "cancel"])
def test_lost_admission_cannot_adopt_another_standby_writer(
    operation, monkeypatch, action
):
    op = operation
    execute(op)
    save = operations.Cursor.save

    def interrupted(cursor, **fields):
        if operations._DISPATCH in fields.get("data", {}):
            raise SystemExit
        return save(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", interrupted)
        with pytest.raises(SystemExit):
            op.run()
    assert op.run("status")["claimed"] and not op.written
    key = op.node.key
    key.write_text(key.read_text().replace("/old", "/" + op.node.node_id))
    with pytest.raises(operations.OperationFailed) as failed:
        op.run(action)
    assert "unexpected standby rewrap progress" in str(failed.value.__cause__)
    assert not op.written and not failed.value.report["evidence"]


@pytest.mark.parametrize("cancel", [False, True])
def test_lost_rename_reply_is_recovered_under_a_new_observation(
    operation, monkeypatch, cancel
):
    op = operation
    execute(op)

    def drop(command, **kwargs):
        result = op.native(command, **kwargs)
        if command[2] == "rewrap-directory-primary":
            raise subprocess.TimeoutExpired(command, 1)
        return result

    with monkeypatch.context() as changed:
        changed.setattr(standby.subprocess, "run", drop)
        with pytest.raises(operations.OperationFailed) as failure:
            op.run()
        assert failure.value.report["error"] == "deadline"
    assert op.run("status")["claimed"] and len(op.written) == 1
    op.peer.fence["held"] = True
    with pytest.raises(operations.OperationFailed):
        op.run()
    op.peer.fence["held"] = False
    if cancel:
        save = operations.Cursor.save

        def lose_cancel(cursor, **fields):
            result = save(cursor, **fields)
            if fields.get("phase") == "cancel":
                raise SystemExit
            return result

        with monkeypatch.context() as changed:
            changed.setattr(operations.Cursor, "save", lose_cancel)
            with pytest.raises(SystemExit):
                op.run("cancel")
        cancelling = op.run("status")
        assert cancelling["phase"] == "cancel" and cancelling["claimed"]
        assert not cancelling["evidence"]
        result = op.run("cancel", expected=cancelling["checkpoint_sha256"])
        assert (
            result["phase"] == "cancelled"
            and result["evidence"]["cancel"]["files"] == 1
        )
    else:
        assert op.run()["phase"] == "verify"
        assert op.run()["phase"] == "publish"
        assert op.run()["phase"] == "retire"
        op.node.start()
        assert op.run()["finished"]
    assert len(op.written) == 1


def test_promotion_during_scratch_setup_blocks_stopped_writer(operation, monkeypatch):
    op = operation
    execute(op)
    dispatch = standby._native_action
    identity = standby.scratch_identity

    def changed(*args, **options):
        output = identity(*args, **options)
        op.peer.fence["held"] = True
        return output

    def before_write(ctx, guard, command, *, deny=False):
        if deny:
            return dispatch(ctx, guard, command, deny=True)
        with monkeypatch.context() as patch:
            patch.setattr(standby, "scratch_identity", changed)
            return dispatch(ctx, guard, command)

    monkeypatch.setattr(standby, "_native_action", before_write)
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert op.peer.fence["held"] and not op.written
    assert op.run("status")["phase"] == "execute"


def test_standby_sample_must_cover_final_mount_check(operation, monkeypatch):
    op = operation
    execute(op)
    deadline = None
    current = standby.current_generations

    def observe(challenge):
        nonlocal deadline
        result = op.observe(challenge)
        state = json.loads(op.checkpoint.read_bytes())["state"]
        if operations._DISPATCH in state["data"]:
            deadline = challenge["deadline"]
        return result

    def slow_controls(pins):
        result = current(pins)
        if deadline is not None:
            patch.setattr(time, "monotonic_ns", lambda: deadline)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(standby, "current_generations", slow_controls)
        with pytest.raises(operations.OperationFailed) as failed:
            op.run(callback=observe)
    report = failed.value.report
    assert report["phase"] == "execute" and report["error"] == "deadline"
    assert "expired standby observation" in str(failed.value.__cause__)
    assert not op.written
    assert op.run(expected=report["checkpoint_sha256"])["phase"] == "verify"
    assert op.written == [op.node.store]


def test_live_admission_is_reacquired_immediately_before_replace(operation):
    op = operation
    execute(op)
    seen = 0

    def withdraw(challenge):
        nonlocal seen
        seen += 1
        if seen >= 3:
            op.peer.proc = None
        return op.observe(challenge)

    with pytest.raises(operations.OperationFailed):
        op.run(callback=withdraw)
    assert seen == 3 and not op.written


def test_cold_return_cannot_switch_process_between_observations(operation):
    op = operation
    publish(op)
    op.node.start()

    def switch(challenge):
        result = op.observe(challenge)
        op.node.start(op.node.proc.pid + 1)
        return result

    with pytest.raises(operations.OperationFailed):
        op.run(callback=switch)
    assert not op.run("status")["finished"]
    assert op.run()["finished"]


def test_missing_or_replayed_observation_never_writes(operation):
    op = operation
    execute(op)
    with pytest.raises(operations.OperationFailed):
        op.run(callback=None, deadline=time.monotonic() + 0.3)
    previous = None

    def replay(challenge):
        nonlocal previous
        if previous is None:
            previous = op.observe(challenge)
        return previous

    with pytest.raises(operations.OperationFailed):
        op.run(callback=replay)
    assert not op.written


@pytest.mark.parametrize(
    "change",
    [
        "same_material",
        "identity",
        "keyring_changed",
        "same_file",
        "marker",
        "database",
        "node",
        "unknown",
    ],
)
def test_reject_ambiguous_role_plans_and_keys(operation, change):
    op = operation
    if change == "same_material":
        path = op.rings["counterpart"]
        obj = json.loads(path.read_bytes())
        obj["keys"][0]["key"] = json.loads(op.rings["successor"].read_bytes())["keys"][
            0
        ]["key"]
        path.write_text(json.dumps(obj))
        op.spec["counterpart_sha256"] = sha(path)
    elif change == "identity":
        op.before["standby"]["identity"]["epoch"] += 1
    elif change == "keyring_changed":
        path = op.rings["successor"]
        path.write_bytes(path.read_bytes() + b"\n")
    elif change == "same_file":
        op.spec["successor"] = op.spec["counterpart"]
    elif change == "marker":
        op.before[op.node.role]["envelope"] = "00" * 32
    elif change == "database":
        op.plan["backend"] = "quepaxa"
    elif change == "node":
        op.before[op.node.role]["node_id"] = "../primary"
    elif change == "unknown":
        op.spec["install"] = True
    with pytest.raises(ValueError):
        op.run()
    assert not op.written


def test_budget_rejection_precedes_any_writer(operation, monkeypatch):
    op = operation
    with monkeypatch.context() as changed:
        changed.setattr(operations, "MAX_CHECKPOINT", 6144)
        with pytest.raises(ValueError, match="checkpoint"):
            op.run()
    op.plan["limits"]["max_bytes"] = 1
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.written


def test_interrupted_private_copy_is_accounted_but_never_replayed(operation):
    op = operation
    stale = op.scratch / (op.plan["operation_id"] + "-leftover")
    stale.mkdir(mode=0o700)
    file = stale / "payload"
    file.write_bytes(b"never use stale observations")
    publish(op)
    op.node.start()
    done = op.run()
    assert done["evidence"]["retire"]["interrupted_scratch"]["retirement_blocked"]
    assert file.read_bytes() == b"never use stale observations"


@pytest.mark.parametrize(
    "flag", ["--data-dir", "--replica-root-dir", "--replica-catalog-path"]
)
def test_rejoin_rejects_changed_runtime_roots(operation, flag):
    op = operation
    publish(op)
    op.node.start()
    op.node.proc.args.extend([flag, str(op.peer.node_root)])
    with pytest.raises(operations.OperationFailed):
        op.run()
    op.node.start(19)
    assert op.run()["finished"]


def test_unobserved_peer_dependency_cannot_enroll(operation):
    op = operation
    op.spec["peer_receipt"]["store_id"] = "e7" * 16
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.written


def test_observer_secret_cannot_alias_any_wrapping_key(operation):
    op = operation
    secret = Path(op.spec["observer_secret"])
    ring = json.loads(op.rings["current"].read_bytes())
    secret.write_bytes(bytes.fromhex(ring["keys"][0]["key"]))
    op.spec["observer_sha256"] = sha(secret)
    with pytest.raises(ValueError, match="independent"):
        op.run()
    assert not op.written


def test_unrelated_failure_is_not_wrong_key_denial(operation, monkeypatch):
    op = operation

    def unrelated(command, **kwargs):
        if (
            command[2] == "verify-directory-key"
            and Path(command[-1]) == op.rings["counterpart"]
            and Path(command[3]) == op.node.key
        ):
            return subprocess.CompletedProcess(
                command, 1, b"", b"antfly storage: key (error.AccessDenied)\n"
            )
        return op.native(command, **kwargs)

    monkeypatch.setattr(standby.subprocess, "run", unrelated)
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.written


def test_initial_unfenced_standby_replays_a_genuinely_empty_journal(operation):
    op = operation
    node = op.node
    node.start(op.before[node.role]["pid"])
    (node.ha_root / "fence.wal/payload").unlink()
    if node.role == "standby":
        active = json.loads(node.pointer.read_bytes())
        active["checkpoint_lsn"] = 11
        node.pointer.write_text(json.dumps(active))
        for name in standby._LOGS[node.role]:
            (node.ha_root / name / "payload").unlink()
    op.spec["before"] = standby.capture_roles(op.cluster)
    node.proc = None
    publish(op)
    node.start()
    assert op.run()["finished"]
    assert not list((node.ha_root / "fence.wal").iterdir())


def test_enrolled_fence_cannot_disappear_into_an_unheld_journal(operation):
    op = operation
    (op.node.ha_root / "fence.wal/payload").unlink()
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.written


def test_empty_fence_enrollment_rejects_replaced_directory(operation):
    op = operation
    node = op.node
    node.start(op.before[node.role]["pid"])
    fence = node.ha_root / "fence.wal"
    (fence / "payload").unlink()
    op.spec["before"] = standby.capture_roles(op.cluster)
    node.proc = None
    fence.rename(node.ha_root / "original")
    fence.mkdir()
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.written


def test_claim_cannot_authorize_missing_replay_history(operation):
    op = operation
    name = standby._LOGS[op.node.role][0]
    directory = op.node.ha_root / name
    (directory / "payload").unlink()
    op.before[op.node.role]["empty_journals"][name] = standby._scope(directory)
    with pytest.raises((ValueError, operations.OperationFailed)):
        op.run()
    assert not op.written


def test_observer_authentication_is_specific_to_the_backend(operation):
    from recovery.operation_voter import _OBSERVER as voter

    secret = os.urandom(32)
    path = operation.scratch / "observation"
    observation = ["a" * 64, operation.before]
    path.write_bytes(voter.seal(secret, b"response", observation))
    with pytest.raises(ValueError, match="unauthenticated"):
        standby._OBSERVER.open(secret, b"response", path, 65536)
    path.write_bytes(standby._OBSERVER.seal(secret, b"response", observation))
    assert standby._OBSERVER.open(secret, b"response", path, 65536) == observation
