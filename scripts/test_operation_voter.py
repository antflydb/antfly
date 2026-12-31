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

"""Stopped voter admission, bounded progress and lost-reply recovery."""

import hashlib
import json
import os
import struct
import subprocess
import sys
import time
import zlib
from types import SimpleNamespace

import pytest

import encryption_operation
import rewrap_stopped_voter as rotate
from recovery import operations, operation_voter as controller
from recovery.replica_roster import CATALOG_GROUP, voter_set_fingerprint
import test_rewrap_stopped_voter
from test_operations import after_receipt_sync

voter = test_rewrap_stopped_voter.voter

DATA = [4, 5, 6]
CATALOG = [1, 2, 3]
GROUPS = {
    "51": dict(voters=list("456"), quorum=2),
    "57": dict(voters=list("456"), quorum=2),
}
CLUSTER = "23" * 16


def process(number):
    member = SimpleNamespace(pid=number, stopped=False)
    member.poll = lambda: 0 if member.stopped else None
    return member


def cursor(group, index=7, prefix=b"Q"):
    from blake3 import blake3

    body = b"QPC6" + struct.pack("<QQQ", int(group), 19, index) + prefix * 32
    return body + blake3(body).digest()


class LocalCluster:
    """Local process handles and catalog replies at the existing client boundary."""

    def __init__(self, backend, volume, replica):
        self.catalog_incarnation = CLUSTER
        self.backend = self.data_backend = backend
        self.voter_generation = None if backend == "raft" else "77" * 16
        self.metadata_procs = [process(n) for n in CATALOG]
        self.data_node_ids = DATA
        self.data_procs = [process(n) for n in DATA]
        self._data_volume = lambda n: volume
        self.applied = 7
        self.term = 11
        self.heartbeat = 3
        self.calls = 0
        self.roots = {}
        self.cursors = {}
        for node in DATA:
            root = volume / f"data-{node}-replicas"
            if node != 4:
                root.mkdir()
                raw = b"AFROOTI1" + struct.pack("<I", 1) + bytes([node]) * 16
                (root / "root_identity.checkpoint").write_bytes(
                    raw + struct.pack("<I", zlib.crc32(raw))
                )
            else:
                replica.root.rename(root)
                replica.paths[:] = [
                    root / p.relative_to(replica.root) for p in replica.paths
                ]
                replica.root = root
            self.roots[node] = int(controller._root(root)["root_id"], 16)
            if backend == "quepaxa":
                for group in GROUPS:
                    path = (
                        root / f"group-{group}" / f"node-{node}" / "quepaxa-applied.v1"
                    )
                    path.parent.mkdir(parents=True)
                    path.write_bytes(cursor(group))
                    self.cursors[node, group] = path

    def metadata_snapshots(self, **kwargs):
        self.calls += 1
        raft = self.backend == "raft"
        stores = []
        intents = []
        for node in DATA:
            statuses = []
            for group in GROUPS:
                intents.append(
                    dict(
                        record=dict(group_id=int(group), local_node_id=node),
                        store_id=node,
                        peer_node_ids=DATA,
                        learner_node_ids=[],
                        serving_state="serving",
                        relocation_generation=6,
                    )
                )
                statuses.append(
                    dict(
                        group_id=int(group),
                        voter_count=3,
                        local_voter=True,
                        voter_set_known=True,
                        joint_consensus=False,
                        transition_pending=False,
                        relocation_generation=6,
                        voter_set_fingerprint=list(voter_set_fingerprint(DATA)),
                        raft_term=self.term if raft else 0,
                        local_leader=raft and node == 5,
                        raft_applied_index=self.applied if raft else 0,
                        raft_membership_index=3 if raft else 0,
                    )
                )
            stores.append(
                dict(
                    store_id=node,
                    node_id=node,
                    group_statuses=statuses,
                    live=True,
                    reporter_incarnation=self.data_procs[DATA.index(node)].pid + 11,
                    replica_root_incarnation=str(self.roots[node]),
                    status_generation=self.heartbeat,
                )
            )
        return [
            dict(
                status=dict(metadata_incarnation=CLUSTER),
                stores=stores,
                placement_intents=intents,
            )
            for _ in CATALOG
        ]

    def metadata_statuses(self, **kwargs):
        return [
            dict(
                metadata_raft_local_node_id=n,
                metadata_raft_term=self.term,
                metadata_raft_leader_id=2,
                metadata_raft_applied_index=self.applied,
                metadata_raft_commit_index=self.applied,
                metadata_raft_voter_count=3,
                metadata_raft_learner_count=0,
                metadata_group_id=CATALOG_GROUP,
                metadata_incarnation=CLUSTER,
                metadata_raft_role="leader" if n == 2 else "follower",
                metadata_raft_local_voter=True,
                metadata_raft_voter_set_fingerprint=voter_set_fingerprint(
                    CATALOG
                ).hex(),
                metadata_raft_joint_consensus=False,
            )
            for n in CATALOG
        ]

    def catalog(self, incarnation):
        return [
            dict(
                version=1,
                node=n,
                group=CATALOG_GROUP,
                epoch=1,
                members=CATALOG,
                incarnation=incarnation,
                generation=self.voter_generation,
                index=self.applied,
                prefix="aa" * 32,
            )
            for n in CATALOG
        ]


@pytest.fixture
def operation(voter, tmp_path):
    backend = json.loads(voter.plan.read_bytes())["backend"]
    cluster = LocalCluster(backend, tmp_path, voter)
    mailbox = tmp_path / "mail"
    mailbox.mkdir(mode=0o700)
    observer = tmp_path / "observer"
    observer.write_bytes(os.urandom(32))
    observer.chmod(0o600)
    secret = tmp_path / "secret"
    secret.write_bytes(os.urandom(32))
    secret.chmod(0o600)
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    before = controller.capture_voters(
        cluster, GROUPS, quepaxa_samples=LocalCluster.catalog
    )
    spec = dict(
        antfly=sys.executable,
        root=str(voter.root),
        current=str(voter.rings[0]),
        successor=str(voter.rings[1]),
        plan=str(voter.plan),
        plan_sha256=hashlib.sha256(voter.plan.read_bytes()).hexdigest(),
        groups=GROUPS,
        voter=4,
        before=before,
        observer_dir=str(mailbox),
        observer_secret=str(observer),
        observer_sha256=hashlib.sha256(observer.read_bytes()).hexdigest(),
    )
    plan = dict(
        version=1,
        operation_id="ab" * 16,
        operation="rewrap",
        backend=backend,
        limits=dict(max_rows=2, max_bytes=1 << 20, memory_bytes=4 << 20, concurrency=1),
        spec=spec,
    )
    document = tmp_path / "operation.json"
    document.write_text(json.dumps(plan))
    args = [
        "--plan",
        str(document),
        "--state-dir",
        str(state),
        "--controller-secret-file",
        str(secret),
    ]
    cluster.data_procs[0].stopped = True
    cluster.heartbeat += 1
    slot = state / (plan["operation_id"] + ".json")
    seen = set()

    def observe(challenge):
        assert challenge["nonce"] not in seen
        seen.add(challenge["nonce"])
        return [
            controller.digest(challenge),
            controller.capture_voters(
                cluster,
                GROUPS,
                offline=None if challenge["phase"] == "retire" else 4,
                quepaxa_samples=LocalCluster.catalog,
            ),
        ]

    def run(action="advance", callback=observe, **kwargs):
        adapter = controller.VoterRewrapAdapter(backend, spec, observe=callback)
        return operations.run(
            plan,
            slot,
            operator_secret=secret.read_bytes(),
            adapter=adapter,
            action=action,
            **kwargs,
        )

    return SimpleNamespace(
        voter=voter,
        plan=plan,
        document=document,
        args=args,
        cluster=cluster,
        run=run,
        observe=observe,
        observer=observer,
        mailbox=mailbox,
    )


def execute_ready(op):
    assert op.run()["phase"] == "prepare"
    assert op.run()["phase"] == "execute"
    assert not op.voter.writes


@pytest.mark.parametrize("voter", ["quepaxa"], indirect=True)
class TestQuePaxaLiveCheckpoints:
    @pytest.mark.parametrize("magic", [None, b"QWG1", b"QWG2", b"QWG3"])
    def test_capture_follows_published_cursor(self, operation, magic):
        from test_collect_quepaxa_data_inventory import write_results
        from test_quepaxa_journals import select, selector_bytes

        root = operation.cluster.cursors[5, "51"].parent
        directory = root
        if magic is not None:
            selected = select(
                root, selector_bytes(magic, cut_hash=b"c" * 32, snapshot_hash=b"c" * 32)
            )
            if magic != b"QWG1":
                directory = selected
            else:
                (selected / "quepaxa-applied.v1").write_bytes(b"staged")
        else:
            (root / "wal").mkdir()
        # The released plaintext layout has no selector. A copied or installed
        # generation can coexist with a stale, otherwise valid root cursor.
        write_results(
            directory,
            b"QPC2" if magic is None else b"QPC7",
            shard=controller.Shard(51, 19),
        )
        sample = controller.capture_voters(
            operation.cluster, GROUPS, offline=4, quepaxa_samples=LocalCluster.catalog
        )
        assert (
            sample["checkpoints"]["5"]["51"]
            == (directory / "quepaxa-applied.v1").read_bytes().hex()
        )
        assert operation.run()["phase"] == "prepare"

    @pytest.mark.parametrize("change", ["publish", "replace", "snapshot", "append"])
    def test_catalog_read_is_fenced_to_selected_generation(self, operation, change):
        from test_quepaxa_journals import select, selector_bytes

        root = operation.cluster.cursors[5, "51"].parent
        if change != "publish":
            selected = select(root, selector_bytes(b"QWG3"))
            (selected / "quepaxa-applied.v1").write_bytes(cursor(51, 21))

        def during_read(cluster, incarnation):
            if change == "append":
                (selected / "wal" / "next").touch()
                (selected / "quepaxa-applied.v1").write_bytes(cursor(51, 22))
            elif change == "snapshot":
                (selected / "quepaxa-compaction-snapshot.v1").write_bytes(b"changed")
            else:
                replacement = select(
                    root, selector_bytes(b"QWG3", generation_id=b"z" * 16)
                )
                (replacement / "quepaxa-applied.v1").write_bytes(cursor(51, 22))
            return cluster.catalog(incarnation)

        def observe():
            return controller.capture_voters(
                operation.cluster, GROUPS, offline=4, quepaxa_samples=during_read
            )

        if change == "append":
            assert observe()["checkpoints"]["5"]["51"] == cursor(51, 21).hex()
        else:
            with pytest.raises(
                ValueError, match="changed QuePaxa checkpoint generation"
            ):
                observe()

    def test_withdrawal_before_catalog_skips_observer(self, operation):
        from recovery import operation_control

        cluster = operation.cluster
        calls = cluster.calls
        with (
            pytest.raises(InterruptedError),
            operation_control.admitted(
                time.monotonic() + 5,
                operation.plan["limits"],
                cancelled=lambda: cluster.calls != calls,
            ),
        ):
            controller.capture_voters(
                cluster,
                GROUPS,
                offline=4,
                quepaxa_samples=lambda *_: pytest.fail("withdrawn observation"),
            )


def test_cli_live_observer_and_bounded_publication(operation):
    op = operation
    preview = encryption_operation.run(["plan", *op.args])
    assert preview["plan"]["estimated"]["files"] == 5
    calls = op.cluster.calls
    assert not op.voter.writes
    with controller.serve_voter_observer(
        op.cluster, op.plan, quepaxa_samples=LocalCluster.catalog
    ):
        progress = []
        previous = preview
        for _ in range(8):
            report = encryption_operation.run(
                ["advance", *op.args, "--if-match", previous["checkpoint_sha256"]]
            )
            progress.append(report["progress"]["files"])
            if report["phase"] == "retire":
                assert report["evidence"]["publish"]["requires_cold_rejoin"]
                assert not report["finished"]
                op.cluster.data_procs[0] = process(10)
            if len(progress) == 3:
                paused = encryption_operation.run(
                    ["pause", *op.args, "--if-match", report["checkpoint_sha256"]]
                )
                assert (
                    paused["paused"]
                    and encryption_operation.run(["status", *op.args]) == paused
                )
                report = encryption_operation.run(
                    ["resume", *op.args, "--if-match", paused["checkpoint_sha256"]]
                )
                assert not report["paused"]
            previous = report
            if report["finished"]:
                break
    assert progress == [0, 0, 2, 4, 5, 5, 5, 5]
    assert report["phase"] == "complete" and report["progress"]["batches"] == 3
    evidence = report["evidence"]
    assert evidence["verify"] == evidence["publish"]
    assert evidence["retire"]["requires_cold_rejoin"] is False
    assert evidence["retire"]["live_groups"] == len(GROUPS)
    assert evidence["retire"]["requires_fleet_reconciliation"]
    assert not evidence["retire"]["keys_destroyed"]
    assert all(p.exists() for p in op.voter.rings)
    assert len(op.voter.writes) == len(set(op.voter.writes)) == 5
    assert not list(op.mailbox.iterdir())
    assert op.cluster.calls - calls >= len(progress) * 2 + 5
    assert op.observer.read_bytes().hex() not in json.dumps(report)
    assert op.run("status") == report


@pytest.mark.parametrize(
    "fault",
    [
        "leader",
        "voter",
        "backend",
        "catalog",
        "quorum",
        "freshness",
        "root",
        "membership",
        "checkpoint",
        "nonce",
    ],
)
def test_no_write_on_untrusted_observation(operation, fault):
    op = operation
    execute_ready(op)

    def corrupt(challenge):
        reply = op.observe(challenge)
        row = reply[1]
        if fault == "leader":
            if op.plan["backend"] == "raft":
                row["leaders"]["51"][1] = "4"
            else:
                row["leaders"]["51"] = [1, "5"]
        elif fault == "voter":
            row["offline"] = 5
        elif fault == "backend":
            row["placement"]["backend"] = (
                "raft" if op.plan["backend"] == "quepaxa" else "quepaxa"
            )
        elif fault == "catalog":
            row["catalog"][0] -= 1
        elif fault == "quorum":
            del row["reports"]["57"]["6"]
        elif fault == "freshness":
            row["heartbeat"]["6"][1] -= 1
        elif fault == "root":
            row["roots"]["4"]["inode"] += 1
        elif fault == "membership":
            row["placement"]["generations"]["57"]["6"] += 1
        elif fault == "checkpoint":
            if op.plan["backend"] == "raft":
                row["reports"]["51"]["5"]["raft_applied_index"] -= 1
            else:
                row["checkpoints"]["5"]["51"] = cursor("51", prefix=b"X").hex()
        else:
            reply[0] = "00" * 32
        return reply

    with pytest.raises(operations.OperationFailed):
        op.run(callback=corrupt)
    assert not op.voter.writes
    assert op.run()["progress"]["files"] == 2


@pytest.mark.parametrize("action", ["advance", "cancel"])
@pytest.mark.parametrize("authorized_rows", [0, 1])
def test_only_dispatched_envelopes_can_be_reconciled(
    operation, monkeypatch, action, authorized_rows
):
    op = operation
    execute_ready(op)
    save = operations.Cursor.save

    def interrupted(cursor, **fields):
        if operations._DISPATCH in fields.get("data", {}):
            if authorized_rows:
                save(cursor, **fields)
            raise SystemExit
        return save(cursor, **fields)

    # A survivor budget can be smaller than the nominal plan limit. Simulate
    # stopping immediately before or after that exact authorization is synced.
    with monkeypatch.context() as patch:
        patch.setattr(
            controller._RecoveryBudget, "batch", lambda _, size, cut: min(1, size)
        )
        patch.setattr(operations.Cursor, "save", interrupted)
        with pytest.raises(SystemExit):
            op.run()
    assert op.run("status")["claimed"] and not op.voter.writes
    for path in op.voter.paths[: authorized_rows + 1]:
        key = path / "directory.key"
        key.write_bytes(key.read_bytes()[:1] + bytes([1]))
    with pytest.raises(operations.OperationFailed) as failed:
        op.run(action)
    assert "outside claimed batch" in str(failed.value.__cause__)
    assert not op.voter.writes and not failed.value.report["evidence"]


def test_reconfirm_before_each_write_and_resume_after_lost_reply(operation):
    op = operation
    execute_ready(op)

    def changed(challenge):
        if op.voter.writes:
            if op.plan["backend"] == "raft":
                op.cluster.term += 1
            else:
                op.cluster.data_procs[2].stopped = True
        return op.observe(challenge)

    with pytest.raises(operations.OperationFailed):
        op.run(callback=changed)
    assert len(op.voter.writes) == 1
    op.cluster.data_procs[2].stopped = False
    assert op.run()["progress"]["files"] == 1
    assert len(op.voter.writes) == 1
    assert op.run()["progress"]["files"] == 3


@pytest.mark.parametrize("writer", [False, True])
def test_rewrap_withdrawal_only_interrupts_disposable_reports(
    operation, monkeypatch, writer
):
    from recovery import operation_control

    execute_ready(operation)
    native = subprocess.run
    stopped = False

    def withdraw(command, **options):
        nonlocal stopped
        if (command[2] == "rewrap-directory-primary") == writer:
            stopped = True
            if writer:
                assert "read_check" not in options
            else:
                options["read_check"]()
                pytest.fail("stopped voter verifier ignored cancellation")
        return native(command, **options)

    with monkeypatch.context() as patch:
        patch.setattr(subprocess, "run", withdraw)
        with (
            pytest.raises(operations.OperationFailed) as failed,
            operation_control.admitted(
                time.monotonic() + 120,
                operation.plan["limits"],
                cancelled=lambda: stopped,
            ),
        ):
            operation.run()
    report = failed.value.report
    assert report["phase"] == "execute" and report["error"] == "interrupted"
    assert len(operation.voter.writes) == int(writer)
    resumed = operation.run(expected=report["checkpoint_sha256"])
    size = 1 if writer else 2
    assert resumed["progress"]["files"] == size
    assert operation.voter.writes == operation.voter.paths[:size]


@pytest.mark.parametrize("committed", [False, True])
def test_expired_writer_reconciles_claimed_batch_before_retry(
    operation, monkeypatch, committed
):
    execute_ready(operation)
    native = subprocess.run
    commands = []

    def expire(command, **options):
        assert 0 < options["timeout"] <= 5
        commands.append(command[2])
        if command[2] != "rewrap-directory-primary":
            return native(command, **options)
        if committed:
            native(command, **options)
        raise subprocess.TimeoutExpired(command, options["timeout"])

    with monkeypatch.context() as patch:
        patch.setattr(subprocess, "run", expire)
        with pytest.raises(operations.OperationFailed) as failure:
            operation.run(deadline=time.monotonic() + 5)
    report = failure.value.report
    assert report["phase"] == "execute" and report["claimed"]
    assert report["error"] == "deadline" and not report["evidence"]
    assert commands[-1] == "rewrap-directory-primary"
    assert len(operation.voter.writes) == int(committed)
    resumed = operation.run(expected=report["checkpoint_sha256"])
    # A committed but unacknowledged envelope consumes this turn. Otherwise
    # the same authorized batch may begin from the last durable prefix.
    size = 1 if committed else 2
    assert resumed["progress"]["files"] == size
    assert operation.voter.writes == operation.voter.paths[:size]
    assert resumed["error"] is None and not resumed["claimed"]


def test_crash_pause_resume_and_cancel_partial_batch(operation, monkeypatch):
    op = operation
    execute_ready(op)
    native = rotate.rewrap

    def interrupted(*args, **options):
        native(*args, **options)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(rotate, "rewrap", interrupted)
        with pytest.raises(KeyboardInterrupt):
            op.run()
    assert op.run("pause")["paused"]
    with pytest.raises(ValueError, match="paused"):
        op.run()
    assert not op.run("resume")["paused"]

    def lose_cancellation():
        raise KeyboardInterrupt

    # The controller must keep the original batch authorization through
    # a second crash while acknowledging the reconciled cancellation.
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "cancelled", lose_cancellation)
        with pytest.raises(KeyboardInterrupt):
            op.run("cancel")
    pending = op.run("status")
    assert pending["phase"] == "cancel" and pending["claimed"]
    assert not pending["evidence"] and len(op.voter.writes) == 1
    result = op.run("cancel", expected=pending["checkpoint_sha256"])
    assert result["phase"] == "cancelled" and result["progress"]["files"] == 1
    assert result["evidence"]["cancel"]["retain_both_keyrings"]
    assert all(p.exists() for p in op.voter.rings)
    assert len(op.voter.writes) == 1


def test_rollback_detected_before_next_write(operation):
    op = operation
    execute_ready(op)
    path = op.voter.paths[0] / "directory.key"
    old = path.read_bytes()
    assert op.run()["progress"]["files"] == 2
    path.write_bytes(old)
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert len(op.voter.writes) == 2


def test_no_publication_after_verified_control_changes(operation):
    op = operation
    execute_ready(op)
    for _ in range(4):
        last = op.run()
    assert last["phase"] == "publish"
    (op.voter.paths[0] / "wal.protection").write_bytes(b"x" * 64)
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert "publish" not in op.run("status")["evidence"]


def test_real_observer_rejects_wrong_stopped_process_and_wrong_secret(operation):
    op = operation
    op.cluster.data_procs[0].stopped = False
    with controller.serve_voter_observer(
        op.cluster, op.plan, quepaxa_samples=LocalCluster.catalog
    ):
        with pytest.raises(operations.OperationFailed):
            encryption_operation.run(["advance", *op.args])
    op.observer.write_bytes(os.urandom(32))
    with pytest.raises(operations.OperationFailed):
        encryption_operation.run(["advance", *op.args])
    assert not op.voter.writes


@pytest.mark.parametrize("limit", ["memory_bytes", "max_bytes"])
def test_cli_bounds_stopped_plan_before_decoding(operation, limit):
    op = operation
    approved = op.voter.plan.read_bytes()
    cutoff = op.plan["limits"]["memory_bytes"] // 32
    if limit == "max_bytes":
        cutoff = op.plan["limits"]["max_bytes"] = len(approved)
    assert len(approved) <= cutoff

    def preview(raw):
        op.voter.plan.write_bytes(raw)
        op.plan["spec"]["plan_sha256"] = hashlib.sha256(raw).hexdigest()
        op.document.write_text(json.dumps(op.plan))
        return encryption_operation.run(["plan", *op.args])

    exact = approved.ljust(cutoff)
    assert preview(exact)["plan"]["estimated"]["plan_bytes"] == cutoff
    # A size failure must precede parsing the invalid trailing byte.
    with pytest.raises(ValueError, match="recovery metadata too large"):
        preview(exact + b"!")
    assert not list((op.mailbox.parent / "state").iterdir())
    assert not op.voter.writes


def test_stopped_voter_reports_inherit_the_turn_budget(operation, monkeypatch):
    from recovery import native, operation_control

    report = native._bounded_report

    def reader(command, **kwargs):
        assert kwargs["deadline"] == operation_control.current().deadline
        kwargs["read_check"]()
        return report(command, **kwargs)

    monkeypatch.setattr(native, "_bounded_report", reader)
    operation.plan["limits"]["memory_bytes"] = budget = 5 << 20
    # The standalone plan capture also uses a bounded reader.
    assert operation.voter.reports == {
        ("verify-directory-key", 512 << 20, subprocess.DEVNULL),
        ("verify-directory-manifest", 512 << 20, subprocess.DEVNULL),
    }
    operation.voter.reports.clear()
    for _ in range(3):
        operation.run()
    assert operation.voter.writes
    assert operation.voter.reports == {
        ("verify-directory-key", budget, subprocess.DEVNULL),
        ("verify-directory-key", budget, subprocess.PIPE),
        ("verify-directory-manifest", budget, subprocess.DEVNULL),
    }


def test_deadline_and_byte_limits(operation):
    op = operation
    op.plan["limits"]["max_bytes"] = 1
    for action in ("plan", "advance"):
        with pytest.raises(ValueError, match="voter inventory exceeds budget"):
            op.run(action)
    assert not list((op.mailbox.parent / "state").iterdir())
    assert not op.voter.writes


def test_expired_or_missing_observer_cannot_authorize(operation):
    op = operation
    with pytest.raises(operations.OperationFailed) as error:
        op.run(callback=None, deadline=time.monotonic() + 0.2)
    assert error.value.report["error"] == "deadline"
    assert not list(op.mailbox.iterdir())
    assert not op.voter.writes


def test_controller_cannot_share_the_observer_secret(operation):
    op = operation
    alias = op.observer.with_name("controller-copy")
    alias.write_bytes(op.observer.read_bytes())
    alias.chmod(0o600)
    args = [*op.args[:-1], str(alias)]
    with pytest.raises(ValueError, match="independent secrets"):
        encryption_operation.run(["advance", *args])
    assert not op.voter.writes


def test_corrupted_observer_authentication_is_rejected(operation, monkeypatch):
    op = operation
    seal = controller._sealed

    def broken(key, purpose, body):
        if purpose == b"response":
            return seal(b"z" * 32, purpose, body)
        return seal(key, purpose, body)

    monkeypatch.setattr(controller, "_sealed", broken)
    with controller.serve_voter_observer(
        op.cluster, op.plan, quepaxa_samples=LocalCluster.catalog
    ):
        with pytest.raises(operations.OperationFailed) as failure:
            encryption_operation.run(["advance", *op.args])
    assert "unauthenticated" in str(failure.value.__cause__)
    assert not op.voter.writes


def test_rejoin_dependencies_and_floors(operation):
    op = operation
    before = op.plan["spec"]["before"]
    op.cluster.applied = 10
    if op.cluster.backend == "quepaxa":
        for peer in (5, 6):
            op.cluster.cursors[peer, "51"].write_bytes(cursor("51", 10))
    during = controller.capture_voters(
        op.cluster, GROUPS, offline=4, quepaxa_samples=LocalCluster.catalog
    )
    op.cluster.data_procs[0] = process(10)

    def rejoin():
        after = controller.capture_voters(
            op.cluster, GROUPS, quepaxa_samples=LocalCluster.catalog
        )
        controller.verify_rejoin(GROUPS, 4, before, during, after)

    if op.cluster.backend == "quepaxa":
        with pytest.raises(ValueError, match="missed"):
            rejoin()
        op.cluster.cursors[4, "51"].write_bytes(cursor("51", 10))
    rejoin()
    op.cluster.data_procs[2] = process(90)
    with pytest.raises(ValueError, match="different roster"):
        rejoin()
    op.cluster.data_procs[2] = process(6)
    op.cluster.data_procs[0] = process(4)
    with pytest.raises(ValueError, match="new process"):
        rejoin()


def test_preserve_witnesses_across_several_turns(operation):
    op = operation
    if op.cluster.backend == "quepaxa":
        op.cluster.cursors[5, "51"].write_bytes(cursor("51", 9))
        assert op.run()["phase"] == "prepare"
        op.cluster.cursors[5, "51"].write_bytes(cursor("51", 11))
        assert op.run()["phase"] == "execute"
        # A slower peer must agree with the witnessed intermediate prefix
        # even after the original peer has moved to a newer checkpoint.
        op.cluster.cursors[6, "51"].write_bytes(cursor("51", 9, prefix=b"x"))
    else:
        op.cluster.applied = 9
        assert op.run()["phase"] == "prepare"
        op.cluster.applied = 11
        assert op.run()["phase"] == "execute"
        op.cluster.applied = 10
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.voter.writes


def test_cancelled_groups_require_matching_terminal_authority(operation, monkeypatch):
    op = operation
    cluster = op.cluster
    if cluster.backend == "raft":
        with pytest.raises(ValueError, match="cancelled owner"):
            controller.capture_voters(
                cluster, GROUPS, offline=4, cancelled_authority=lambda: {}
            )
        return
    active = {"51": GROUPS["51"]}
    terminal = dict(
        cluster=CLUSTER,
        voter=4,
        revision=9,
        owners={"57": "ba" * 32},
        plan_blake3="1a" * 32,
        cohort_blake3="1b" * 32,
        projection_sha256="1c" * 32,
    )
    original = cluster.metadata_snapshots
    kwargs = dict(
        quepaxa_samples=LocalCluster.catalog, cancelled_authority=lambda: dict(terminal)
    )
    with pytest.raises(ValueError, match="active placement"):
        controller.capture_voters(cluster, active, offline=4, **kwargs)

    def published(**options):
        snapshots = original(**options)
        for snapshot in snapshots:
            snapshot["placement_intents"] = [
                p
                for p in snapshot["placement_intents"]
                if p["record"]["group_id"] == 51
            ]
        return snapshots

    monkeypatch.setattr(cluster, "metadata_snapshots", published)
    cluster.data_procs[0].stopped = False
    before = controller.capture_voters(cluster, active, **kwargs)
    op.plan["spec"].update(groups=active, before=before)
    cluster.data_procs[0].stopped = True
    cluster.heartbeat += 1

    def capture(challenge):
        return [
            controller.digest(challenge),
            controller.capture_voters(cluster, active, offline=4, **kwargs),
        ]

    assert op.run(callback=capture)["phase"] == "prepare"
    assert op.run(callback=capture)["phase"] == "execute"
    terminal["revision"] += 1
    with pytest.raises(operations.OperationFailed):
        op.run(callback=capture)
    assert not op.voter.writes
    terminal["revision"] -= 1
    assert op.run(callback=capture)["progress"]["files"] == 2


@pytest.mark.parametrize("independent", [True, False])
def test_account_dependencies_survive_resume(operation, monkeypatch, independent):
    op = operation
    voter = op.voter
    common, extra, auth = test_rewrap_stopped_voter.data_auth_command(
        voter, monkeypatch, independent=independent, custom=True
    )
    common[common.index("--root") + 1] = str(voter.root)
    approved = test_rewrap_stopped_voter.approve_data_auth(voter, [*common, *extra])
    spec = op.plan["spec"]
    spec["plan_sha256"] = approved[-1]
    for field, path in zip(extra[::2], extra[1::2], strict=True):
        spec[field[2:].replace("-", "_")] = path
    preview = op.run("plan")["plan"]
    assert set(preview["dependencies"]) == (
        {"old", "new", "archive"} if independent else {"old", "new"}
    )
    assert preview["estimated"]["files"] == len(voter.paths) + int(not independent)
    for _ in range(9):
        result = op.run()
        if result["phase"] == "retire":
            op.cluster.data_procs[0] = process(10)
        if result["finished"]:
            break
    assert result["phase"] == "complete"
    assert (
        "verify-auth-store",
        op.plan["limits"]["memory_bytes"],
        subprocess.DEVNULL,
    ) in voter.reports
    assert voter.writes == voter.paths + ([] if independent else [auth])
    assert (auth / "directory.key").read_bytes()[-1] == (2 if independent else 1)


@pytest.mark.parametrize("committed", [0, 1])
def test_voter_sample_must_cover_last_inventory_walk(operation, monkeypatch, committed):
    op = operation
    execute_ready(op)
    dispatched = False
    deadline = None
    check_inputs = rotate.check_rotation_inputs

    def arm():
        nonlocal dispatched
        dispatched = True

    def observe(challenge):
        nonlocal deadline
        deadline = challenge["deadline"]
        return op.observe(challenge)

    def slow_inputs(*args):
        check_inputs(*args)
        if dispatched and len(op.voter.writes) == committed:
            patch.setattr(time, "monotonic_ns", lambda: deadline)

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "execute", arm, dispatch=True)
        patch.setattr(rotate, "check_rotation_inputs", slow_inputs)
        with pytest.raises(operations.OperationFailed) as failed:
            op.run(callback=observe)
    report = failed.value.report
    assert report["phase"] == "execute" and report["error"] == "deadline"
    assert "expired voter observation" in str(failed.value.__cause__)
    assert op.voter.writes == op.voter.paths[:committed]
    # Only the next turn may obtain a fresh lease. Reconcile a committed
    # prefix before admitting any further envelopes.
    resumed = op.run(expected=report["checkpoint_sha256"])
    size = committed or op.plan["limits"]["max_rows"]
    assert resumed["progress"]["files"] == size
    assert op.voter.writes == op.voter.paths[:size]


def test_admission_withdrawn_during_inventory_prevents_replace(operation, monkeypatch):
    op = operation
    execute_ready(op)
    inspect = rotate.inspect_rotation

    def interrupt(*args, **opts):
        row = inspect(*args, **opts)
        op.cluster.metadata_procs[1].stopped = True
        return row

    monkeypatch.setattr(rotate, "inspect_rotation", interrupt)
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert not op.voter.writes


def _published(operation):
    for _ in range(12):
        report = operation.run()
        if report["phase"] == "retire":
            assert report["evidence"]["publish"]["requires_cold_rejoin"]
            assert not report["finished"]
            return report
    pytest.fail("voter did not reach rejoin barrier")


@pytest.mark.parametrize("action", ["advance", "cancel"])
@pytest.mark.parametrize("fault", ["lost_quorum", "deadline"])
def test_voter_rechecks_receipt_after_sync(operation, monkeypatch, action, fault):
    op = operation
    execute_ready(op)
    assert op.run()["progress"]["files"] == 2
    before = op.run("status")
    synced = False
    monotonic = time.monotonic
    deadline = monotonic() + 10

    def synced_receipt():
        nonlocal synced
        synced = True

    def observer(challenge):
        result = op.observe(challenge)
        if synced and fault == "lost_quorum":
            del result[1]["reports"]["57"]["6"]
        return result

    phase = "execute" if action == "advance" else "cancelled"
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, phase, synced_receipt)
        if fault == "deadline":
            patch.setattr(
                time, "monotonic", lambda: deadline if synced else monotonic()
            )
        with pytest.raises(operations.OperationFailed) as caught:
            op.run(action, callback=observer, deadline=deadline)
    report = caught.value.report
    assert synced and report == op.run("status")
    assert report["claimed"] and not report["finished"] and not report["evidence"]
    assert report["phase"] == ("execute" if action == "advance" else "cancel")
    assert report["progress"] == before["progress"]
    if fault == "deadline":
        assert report["error"] == "deadline"
    count = len(op.voter.writes)
    assert count == (4 if action == "advance" else 2)
    retry = op.run(action, expected=report["checkpoint_sha256"])
    assert retry["phase"] == phase
    assert retry["progress"]["files"] == count and len(op.voter.writes) == count


def test_voter_publication_rejects_lost_quorum_during_sync(operation, monkeypatch):
    op = operation
    for _ in range(10):
        if op.run()["phase"] == "publish":
            break
    else:
        pytest.fail("publication not reached")
    samples = []

    def changed(challenge):
        result = op.observe(challenge)
        if samples:
            del result[1]["reports"]["57"]["6"]
        return result

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "retire", lambda: samples.append("lost"))
        with pytest.raises(operations.OperationFailed):
            op.run(callback=changed)
    held = op.run("status")
    assert held["phase"] == "publish" and held["claimed"]
    assert "publish" not in held["evidence"]
    report = op.run()
    assert report["phase"] == "retire" and report["wait_for"] == "cold_rejoin"
    op.cluster.data_procs[0] = process(13)
    assert op.run()["finished"] and len(op.voter.writes) == 5


def test_cli_max_turns_stops_at_rejoin_and_resumes_the_same_receipt(operation):
    op = operation
    with controller.serve_voter_observer(
        op.cluster, op.plan, quepaxa_samples=LocalCluster.catalog
    ):
        report = encryption_operation.run(["advance", *op.args, "--max-turns", "20"])
        assert (
            report["phase"] == "retire"
            and not report["claimed"]
            and not report["finished"]
        )
        assert report["evidence"]["publish"]["requires_cold_rejoin"]
        with pytest.raises(operations.OperationFailed):
            encryption_operation.run(["advance", *op.args])
        stopped = encryption_operation.run(["status", *op.args])
        assert not stopped["finished"] and stopped["claimed"]
        assert "retire" not in stopped["evidence"]
        op.cluster.data_procs[0] = process(11)
        result = encryption_operation.run(
            [
                "advance",
                *op.args,
                "--max-turns",
                "20",
                "--if-match",
                stopped["checkpoint_sha256"],
            ]
        )
    assert (
        result["phase"] == "complete"
        and result["evidence"]["publish"] == report["evidence"]["publish"]
    )
    recovery = result["evidence"]["retire"]
    assert recovery["requires_cold_rejoin"] is False
    assert len(recovery["rejoin_sha256"]) == len(recovery["stopped_cut_sha256"]) == 64
    assert recovery["rejoin_sha256"] != recovery["stopped_cut_sha256"]
    assert (
        recovery["requires_fleet_reconciliation"] is True
        and recovery["keys_destroyed"] is False
    )
    assert len(op.voter.writes) == 5


def test_published_voter_cannot_finish_before_rejoin_or_write_to_live_replica(
    operation, monkeypatch
):
    op = operation
    published = _published(op)
    with pytest.raises(ValueError, match="authorized"):
        op.run("cancel")
    assert op.run("pause")["paused"]
    op.cluster.data_procs[0] = process(12)
    with pytest.raises(ValueError, match="paused"):
        op.run()
    assert not op.run("resume")["paused"]
    monkeypatch.setattr(
        rotate, "run", lambda *a, **k: pytest.fail("live rejoin used stopped-voter API")
    )
    done = op.run()
    assert done["evidence"]["publish"] == published["evidence"]["publish"]
    assert done["finished"] and done == op.run()
    assert len(op.voter.writes) == 5


@pytest.mark.parametrize(
    "changed",
    [
        "process",
        "survivor",
        "reporter",
        "catalog",
        "term",
        "placement",
        "quorum",
        "membership",
        "cancelled",
        "generation",
        "cut",
        "root",
        "target_heartbeat",
    ],
)
def test_changed_rejoin_between_challenges_fails_closed(operation, changed):
    op = operation
    report = _published(op)
    op.cluster.data_procs[0] = process(12)
    calls = 0

    def churn(challenge):
        nonlocal calls
        reply = op.observe(challenge)
        sample = reply[1]
        calls += 1
        if calls == 2:
            if changed == "process":
                sample["processes"]["data"]["4"] += 1
            elif changed == "survivor":
                sample["processes"]["data"]["6"] += 1
            elif changed == "reporter":
                sample["heartbeat"]["4"][0] = "100"
            elif changed == "catalog":
                sample["catalog"][0] -= 1
            elif changed == "term":
                if op.cluster.backend == "raft":
                    sample["leaders"]["catalog"][0] += 1
                else:
                    sample["catalog"][1] = "11" * 32
            elif changed == "placement":
                sample["placement"]["backend"] = "unrelated"
            elif changed == "quorum":
                del sample["reports"]["51"]["6"]
            elif changed == "membership":
                sample["reports"]["51"]["4"]["transition_pending"] = True
            elif changed == "cancelled":
                sample["cancelled"] = {}
            elif changed == "generation":
                sample["generation"] = "123"
            elif changed == "cut":
                if op.cluster.backend == "raft":
                    sample["reports"]["51"]["4"]["raft_applied_index"] -= 1
                else:
                    sample["checkpoints"]["4"]["51"] = cursor("51", prefix=b"X").hex()
            elif changed == "root":
                sample["roots"]["4"]["inode"] += 1
            elif changed == "target_heartbeat":
                sample["heartbeat"]["4"][1] = 0
        return reply

    with pytest.raises(operations.OperationFailed):
        op.run(callback=churn)
    stopped = op.run("status")
    assert calls == 2 and stopped["phase"] == "retire"
    assert stopped["evidence"] == report["evidence"]
    assert op.run()["phase"] == "complete" and len(op.voter.writes) == 5


@pytest.mark.parametrize("member", ["envelope", "marker", "predecessor", "successor"])
def test_rejoin_reopens_published_physical_controls(operation, member):
    op = operation
    _published(op)
    op.cluster.data_procs[0] = process(15)
    path = {
        "envelope": op.voter.paths[-1] / "directory.key",
        "marker": op.voter.paths[-2] / "wal.protection",
        "predecessor": op.voter.rings[0],
        "successor": op.voter.rings[1],
    }[member]
    raw = path.read_bytes()
    path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    with pytest.raises(operations.OperationFailed):
        op.run()
    assert "retire" not in op.run("status")["evidence"]
    path.write_bytes(raw)
    assert op.run()["finished"] and len(op.voter.writes) == 5


def test_lost_rejoin_reply_requires_two_new_observations_before_completion(
    operation, monkeypatch
):
    op = operation
    _published(op)
    op.cluster.data_procs[0] = process(12)

    class LostReply(BaseException):
        pass

    save = operations.Cursor.save

    def lost(cursor, **fields):
        if fields.get("phase") == "complete":
            raise LostReply()
        return save(cursor, **fields)

    with monkeypatch.context() as m:
        m.setattr(operations.Cursor, "save", lost)
        with pytest.raises(LostReply):
            op.run()
    assert op.run("status")["claimed"]
    op.cluster.data_procs[0].stopped = True
    with pytest.raises(operations.OperationFailed):
        op.run()
    op.cluster.data_procs[0] = process(13)
    calls = op.cluster.calls
    assert op.run()["finished"] and op.cluster.calls >= calls + 2
    assert len(op.voter.writes) == 5


def test_outage_persists_intermediate_quorum_witness_through_rejoin(operation):
    op = operation
    if op.cluster.backend == "quepaxa":
        op.cluster.cursors[5, "51"].write_bytes(cursor("51", 9))
        assert op.run()["phase"] == "prepare"
        op.cluster.cursors[5, "51"].write_bytes(cursor("51", 11))
        _published(op)
        op.cluster.cursors[4, "51"].write_bytes(cursor("51", 11))
        op.cluster.cursors[6, "51"].write_bytes(cursor("51", 9, prefix=b"X"))
    else:
        op.cluster.applied = 9
        assert op.run()["phase"] == "prepare"
        op.cluster.applied = 11
        _published(op)
        op.cluster.applied = 10
    op.cluster.data_procs[0] = process(11)
    with pytest.raises(operations.OperationFailed):
        op.run()
    if op.cluster.backend == "quepaxa":
        op.cluster.cursors[6, "51"].write_bytes(cursor("51", 9))
    else:
        op.cluster.applied = 11
    assert op.run()["phase"] == "complete"


def test_publication_receipt_is_authenticated_before_rejoin(operation):
    op = operation
    _published(op)
    op.cluster.data_procs[0] = process(11)
    path = op.mailbox.parent / "state" / (op.plan["operation_id"] + ".json")
    raw = path.read_bytes()
    doc = json.loads(raw)
    doc["state"]["evidence"]["publish"]["directory_keys_sha256"] = "00" * 32
    path.write_bytes(json.dumps(doc).encode())
    observed = op.cluster.calls
    with pytest.raises(ValueError):
        op.run()
    assert op.cluster.calls == observed
    path.write_bytes(raw)
    assert op.run()["phase"] == "complete"


def test_stopped_plan_pin_survives_adapter_construction(operation, monkeypatch):
    op = operation
    _published(op)
    op.cluster.data_procs[0] = process(11)
    plan = op.voter.plan
    raw = plan.read_bytes()
    initial = controller.VoterRewrapAdapter.rejoin_pins

    def replace(self, ctx):
        plan.write_bytes(raw + b"\n")
        return initial(self, ctx)

    with monkeypatch.context() as m:
        m.setattr(controller.VoterRewrapAdapter, "rejoin_pins", replace)
        with pytest.raises(operations.OperationFailed):
            op.run()
    plan.write_bytes(raw)
    assert op.run()["phase"] == "complete"


def test_changed_live_key_between_rejoin_observations(operation):
    op = operation
    _published(op)
    op.cluster.data_procs[0] = process(11)
    path = op.voter.paths[1] / "directory.key"
    raw = path.read_bytes()

    def change(challenge):
        result = op.observe(challenge)
        path.write_bytes(raw + b"different")
        return result

    with pytest.raises(operations.OperationFailed):
        op.run(callback=change)
    assert "retire" not in op.run("status")["evidence"]
    path.write_bytes(raw)
    assert op.run()["phase"] == "complete"


def test_preflight_rejects_oversized_rejoin_before_first_envelope(
    operation, monkeypatch
):
    op = operation
    monkeypatch.setattr(operations, "MAX_CHECKPOINT", 8192)
    with pytest.raises(ValueError, match="voter recovery exceeds checkpoint budget"):
        encryption_operation.run(["plan", *op.args])
    with pytest.raises(ValueError, match="voter recovery exceeds checkpoint budget"):
        op.run()
    assert not op.voter.writes
    assert not list((op.mailbox.parent / "state").glob("*.json"))


def _reserve_minimum_budget(op, monkeypatch):
    budget = operations.MAX_CHECKPOINT
    # Use binary search to find the smallest supported budget for this exact
    # plan. The complete path including return from an interrupted rejoin
    # must fit at this limit.
    low = 1
    while low < budget:
        limit = (low + budget) // 2
        monkeypatch.setattr(operations, "MAX_CHECKPOINT", limit)
        try:
            controller.VoterRewrapAdapter(op.cluster.backend, op.plan["spec"])
        except ValueError as exc:
            assert "voter recovery exceeds checkpoint budget" in str(exc)
            low = limit + 1
        else:
            budget = limit
    monkeypatch.setattr(operations, "MAX_CHECKPOINT", budget)
    return budget


def test_publication_and_rejoin_fit_reserved_checkpoint(operation, monkeypatch):
    op = operation
    budget = _reserve_minimum_budget(op, monkeypatch)
    stopped = _published(op)
    assert stopped["progress"]["batches"] == (
        5 if op.cluster.backend == "quepaxa" else 3
    )
    with pytest.raises(operations.OperationFailed):
        op.run()
    op.cluster.data_procs[0] = process(11)
    assert op.run()["phase"] == "complete"
    state = op.mailbox.parent / "state" / (op.plan["operation_id"] + ".json")
    document = json.loads(state.read_bytes())["state"]
    assert state.stat().st_size <= budget
    assert "outage_reports" not in document["data"]
    assert len(document["data"]["outage_sha256"]) == 64


def test_complete_rejoin_input_budget_is_required_before_writing(operation):
    op = operation
    op.plan["limits"]["max_bytes"] = op.voter.plan.stat().st_size + 1
    with pytest.raises(operations.OperationFailed) as failed:
        op.run()
    assert "rejoin verification exceeds input budget" in str(failed.value.__cause__)
    assert not op.voter.writes


def test_expanding_quorum_progress_stops_before_writing_without_checkpoint_space(
    operation, monkeypatch
):
    op = operation
    _reserve_minimum_budget(op, monkeypatch)
    execute_ready(op)
    if op.cluster.backend == "quepaxa":
        fast = op.cluster.cursors[5, "51"]
        sequence = iter(range(9, 200))

        def observe(challenge):
            fast.write_bytes(cursor("51", next(sequence)))
            return op.observe(challenge)

        with pytest.raises(operations.OperationFailed) as failed:
            op.run(callback=observe)
        assert "survivor catch-up" in str(failed.value.__cause__)
        assert not op.voter.writes
        op.cluster.cursors[6, "51"].write_bytes(fast.read_bytes())
    else:
        # Raft stores fixed-width upper bounds even across large index jumps.
        op.cluster.applied = 2**64 - 1
    assert op.run()["progress"]["files"] == (
        1 if op.cluster.backend == "quepaxa" else 2
    )


def test_rejoin_observation_limit_is_budgeted_before_stopped_writes(
    operation, monkeypatch
):
    op = operation
    adapter = controller.VoterRewrapAdapter(op.cluster.backend, op.plan["spec"])
    monkeypatch.setattr(controller, "_MAX_INPUT", adapter.budget.observation - 1)
    with pytest.raises(ValueError, match="voter inventory exceeds budget"):
        operations.run(
            op.plan,
            op.mailbox.parent / "state" / (op.plan["operation_id"] + ".json"),
            operator_secret=(op.mailbox.parent / "secret").read_bytes(),
            adapter=adapter,
            action="advance",
        )
    assert not list((op.mailbox.parent / "state").iterdir())
    assert not op.voter.writes
