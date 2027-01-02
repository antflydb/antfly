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

"""Managed Raft cohort rotation on Raft and QuePaxa deployment hosts."""

import hashlib
import io
import json
import secrets
import zlib
import time
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation
from recovery import operation_control, operation_rotation as rotation, operations
from recovery.evidence import RecoveryDeadlineExceeded, canonical_json_sha256 as digest
from test_operation_managed import advance_to
from test_operations import after_receipt_sync


@pytest.fixture(params=["raft", "quepaxa"])
def case(tmp_path, request, monkeypatch):
    monkeypatch.delenv("ANTFLY_TOKEN", raising=False)
    monkeypatch.setenv("ANTFLY_USERNAME", "cohort-admin")
    monkeypatch.setenv("ANTFLY_PASSWORD", secrets.token_hex(16))
    home = tmp_path.resolve()
    state, mailbox = home / "state", home / "mailbox"
    state.mkdir(mode=0o700)
    mailbox.mkdir(mode=0o700)
    key = home / "operator.key"
    secret = secrets.token_bytes(32)
    key.touch(mode=0o600)
    key.write_bytes(secret)
    target = dict(
        group=28,
        store_id=5,
        sequence=1,
        field_key_id="next-field",
        file_key_id="next-disk",
        origin="http://127.0.0.1:8831",
        incarnation="10" * 16,
        file_id="11" * 16,
        policy="12" * 16,
        cohort="13" * 32,
        binding="14" * 32,
        keys_sha256="15" * 32,
        roots_sha256="16" * 32,
        previous=None,
        voters=[4, 5, 6],
    )
    plan = dict(
        version=1,
        backend=request.param,
        operation="rotate",
        operation_id=secrets.token_hex(16),
        limits=dict(
            max_rows=32, memory_bytes=16 << 20, max_bytes=1 << 20, concurrency=1
        ),
        spec=dict(
            target=target,
            observer_dir=str(mailbox),
            observer_secret=str(key),
            observer_sha256=hashlib.sha256(secret).hexdigest(),
        ),
    )
    h = SimpleNamespace(
        plan=plan,
        target=target,
        transport=rotation._post,
        secret=secrets.token_bytes(32),
        observer=secret,
        state=state,
        checkpoint=state / (plan["operation_id"] + ".json"),
        phase="installed",
        calls=[],
        mutate=[],
        replay=None,
        damage={},
        unknown=False,
        reporter=8,
        stale=False,
        row=dict(
            target=digest(target),
            pid=101,
            startup="99" * 32,
            selector=None,
            receipt=None,
            term=7,
            leader=4,
            live={str(n): [str(n + 3), 4] for n in target["voters"]},
            indexes={str(n): 18 for n in target["voters"]},
        ),
    )

    def post(expected, payload, deadline, *, auth=None, before_send=None):
        assert deadline > time.monotonic() and expected["origin"] == target["origin"]
        if before_send is not None:
            before_send()
        assert tuple(payload[k] for k in rotation._REQUEST) == (
            5,
            1,
            "next-disk",
            "next-field",
        )
        expected_binding = list(bytes.fromhex(target["binding"]))
        if "expected_binding" in payload:
            assert payload["expected_binding"] == expected_binding
        else:
            assert payload["inspect_only"] and h.phase == "installed"
        assert payload["nonce"] not in [r["nonce"] for r in h.calls]
        h.calls.append(payload)
        if not payload["inspect_only"]:
            h.mutate.append(payload)
            assert h.phase == "installed"
            h.phase = "rotation_authorized"
            if h.unknown:
                raise TimeoutError("lost publication")
            # Legacy mutation receipts cannot serve as a challenge response.
            return dict(file_id=[17] * 16, phase="rotation_selected")
        empty = h.phase == "installed"
        proof = dict(
            nonce=payload["nonce"],
            binding=expected_binding,
            cohort=list(bytes.fromhex(target["cohort"])),
            reporter=h.reporter,
            cut_term=0 if empty else 6,
            cut_index=0 if empty else 18,
            manifest_sha256=[0 if empty else 25] * 32,
        )
        proof.update(h.damage)
        return dict(file_id=[17] * 16, phase=h.phase, rotation=proof)

    monkeypatch.setattr(rotation, "_post", post)

    def observe(challenge):
        return [h.replay or digest(challenge), deepcopy(h.row)]

    def turn(action="advance", **kwargs):
        return operations.run(
            plan,
            h.checkpoint,
            operator_secret=h.secret,
            adapter=rotation.ManagedReplicaRotationAdapter(plan, observe=observe),
            action=action,
            **kwargs,
        )

    def ready():
        result = advance_to(turn, "publish")
        assert not h.mutate and result["evidence"]["verify"]["applied_prefix"] == 18
        assert turn()["publication_started"] and not h.mutate

    def select():
        ready()
        assert turn()["phase"] == "publish"
        assert len(h.mutate) == 1 and h.calls[-1]["inspect_only"] is True
        h.phase = "rotation_selected"
        h.row["selector"] = "22" * 32
        assert turn()["phase"] == "retire"

    def stop():
        h.row["startup"] = "88" * 32
        h.row["receipt"] = dict(
            selector="22" * 32,
            cut_term=6,
            cut_index=18,
            manifest_sha256="19" * 32,
            capture="24" * 32,
            generation="25" * 32,
        )
        h.row["live"].pop("5")
        h.row["indexes"].pop("5")

    def restart():
        h.row.update(receipt=None, pid=201)
        h.row["live"]["5"] = ["9", 1]
        h.row["indexes"]["5"] = 18
        h.reporter = 9

    h.turn, h.ready, h.select, h.stop, h.restart = turn, ready, select, stop, restart
    return h


def test_rotation_connect_spends_parent_deadline_before_sending(monkeypatch):
    class Connection:
        def __init__(self, *args, timeout):
            assert timeout == 2
            self.sock = self

        def connect(self):
            monkeypatch.setattr(time, "monotonic", lambda: 13)

        def settimeout(self, timeout):
            pytest.fail("an expired connection cannot send a rotation request")

        def close(self):
            pass

    monkeypatch.setattr(rotation.http.client, "HTTPConnection", Connection)
    monkeypatch.setattr(time, "monotonic", lambda: 10)
    limits = dict(max_rows=1, memory_bytes=4 << 20, max_bytes=1024, concurrency=1)
    target = dict(origin="http://127.0.0.1:8831", group=28)
    with (
        pytest.raises(RecoveryDeadlineExceeded),
        operation_control.admitted(12, limits),
    ):
        rotation._post(target, {}, 30, auth=("operator", "test"))


@contextmanager
def _rotation_transport(case, monkeypatch, deadline, events, *, expire=None):
    server = rotation._post
    later = time.monotonic_ns() + 2 * rotation.SAMPLE_NS

    def event(name):
        if expire == name and name not in events:
            patch.setattr(time, "monotonic_ns", lambda: later)
            patch.setattr(time, "monotonic", lambda: later / 1e9)
        events.append(name)

    class Reply(io.BytesIO):
        status = 202

        def isclosed(self):
            return self.closed

        def read1(self, size):
            event("reply")
            return self.read(1)

    class Connection:
        def __init__(self, *args, timeout):
            self.sock = self

        def connect(self):
            event("connect")

        def settimeout(self, timeout):
            assert 0 < timeout <= 30

        def request(self, method, path, body, headers):
            assert method == "POST"
            self.result = server(case.target, json.loads(body), deadline)

        def getresponse(self):
            self.sock = None  # Connection: close
            return Reply(json.dumps(self.result).encode())

        def close(self):
            events.append("closed")

    def post(target, payload, deadline, *, auth=None, before_send=None):
        if payload["inspect_only"]:
            assert before_send is None
            return server(target, payload, deadline, auth=auth)
        assert callable(before_send)
        return case.transport(
            target, payload, deadline, auth=auth, before_send=before_send
        )

    with monkeypatch.context() as patch:
        patch.setattr(rotation.http.client, "HTTPConnection", Connection)
        patch.setattr(rotation, "_post", post)
        yield


@pytest.mark.parametrize("stop", ["connect", "reply"])
def test_rotation_withdrawal_reconciles_exactly_one_dispatch(case, monkeypatch, stop):
    case.ready()
    events = []
    deadline = time.monotonic() + 30
    with _rotation_transport(case, monkeypatch, deadline, events):
        with (
            pytest.raises(operations.OperationFailed) as failed,
            operation_control.admitted(
                deadline, case.plan["limits"], cancelled=lambda: stop in events
            ),
        ):
            case.turn(deadline=deadline)
    assert failed.value.report["error"] == "interrupted"
    assert events == (
        ["connect", "closed"] if stop == "connect" else ["connect", "reply", "closed"]
    )
    assert len(case.mutate) == int(stop == "reply")
    state = json.loads(case.checkpoint.read_bytes())["state"]
    assert state["data"][operations._DISPATCH]["member"] == case.plan["operation_id"]
    assert case.turn()["phase"] == "publish" and len(case.mutate) == 1


@pytest.mark.parametrize("expire", ["connect", "reply"])
def test_rotation_observer_expires_before_send_or_after_admission(
    case, monkeypatch, expire
):
    case.ready()
    events = []
    deadline = time.monotonic() + 30
    with _rotation_transport(case, monkeypatch, deadline, events, expire=expire):
        if expire == "connect":
            with pytest.raises(operations.OperationFailed) as failed:
                case.turn(deadline=deadline)
            assert failed.value.report["error"] == "observation_unavailable"
            assert "stale rotation admission" in str(failed.value.__cause__)
            assert events == ["connect", "closed"] and not case.mutate
            state = json.loads(case.checkpoint.read_bytes())["state"]
            intent = state["data"][operations._DISPATCH]
            assert intent["member"] == case.plan["operation_id"]
        else:
            assert case.turn(deadline=deadline)["phase"] == "publish"
            assert "reply" in events and len(case.mutate) == 1
    # A fresh turn reconciles an unsent intent or observes the accepted one.
    assert case.turn()["phase"] == "publish" and len(case.mutate) == 1


def test_lost_post_and_rejoin_on_independent_controller_turns(case):
    h = case
    assert h.turn("plan")["phase"] == "plan" and not h.calls
    h.ready()
    h.unknown = True
    with pytest.raises(operations.OperationFailed) as exc:
        h.turn()
    assert exc.value.report["error"] == "deadline"
    intent = json.loads(h.checkpoint.read_bytes())["state"]["data"][
        operations._DISPATCH
    ]
    assert intent["member"] == h.plan["operation_id"]
    assert h.turn("pause")["paused"]
    assert not h.turn("resume")["paused"]
    with pytest.raises(ValueError, match="publication"):
        h.turn("cancel")
    h.row["pid"] += 10
    h.row["live"]["5"] = ["10", 1]
    h.reporter = 10
    assert h.turn()["phase"] == "publish"
    assert (
        operations._DISPATCH
        not in json.loads(h.checkpoint.read_bytes())["state"]["data"]
    )
    h.phase = "rotation_committed"
    assert h.turn()["phase"] == "publish"
    h.phase = "rotation_selected"
    h.row["selector"] = "22" * 32
    published = h.turn()
    assert published["evidence"]["publish"]["requires_cold_rejoin"]
    assert "stopped_verified" not in published["progress"]
    assert published["wait_for"] == "stopped_recovery"
    assert h.turn("status")["wait_for"] == "stopped_recovery"
    with pytest.raises(operations.OperationFailed):
        h.turn()
    h.stop()
    stopped = h.turn()
    assert not stopped["finished"] and stopped["progress"]["stopped_verified"]
    assert stopped["wait_for"] == "cold_rejoin"
    assert h.turn("status")["wait_for"] == "cold_rejoin"
    h.restart()
    result = h.turn()
    assert result["phase"] == "complete" and len(h.mutate) == 1
    assert "stopped_verified" not in result["progress"]
    assert result["wait_for"] is None
    assert result["evidence"]["retire"]["successor_only"]
    assert not result["evidence"]["retire"]["key_retired"]
    assert h.turn() == result
    for private in (
        "next-field",
        "next-disk",
        "cohort-admin",
        "127.0.0.1",
        str(h.state),
    ):
        assert private not in json.dumps(result)


@pytest.mark.parametrize("limit", ["max_rows", "max_bytes"])
def test_rotation_budget_checked_before_claim(case, limit):
    bounds = {"max_rows": len(case.target["voters"]), "max_bytes": rotation._LIMIT}
    case.plan["limits"].update(bounds)
    case.plan["limits"][limit] -= 1
    for action in ("plan", "advance", "cancel"):
        with pytest.raises(ValueError, match="managed cohort exceeds plan"):
            case.turn(action)
        assert not case.checkpoint.exists() and not case.calls
    case.plan["limits"][limit] += 1
    assert case.turn("plan")["phase"] == "plan" and not case.calls
    assert case.turn("cancel")["evidence"]["cancel"]["submitted"] is False


def test_cancel_before_admission_does_not_need_server(case, monkeypatch):
    assert advance_to(case.turn, "publish")
    assert case.turn("pause")["paused"]
    assert not case.turn("resume")["paused"]
    monkeypatch.delenv("ANTFLY_PASSWORD")
    assert case.turn("cancel")["phase"] == "cancelled"
    assert not case.mutate


@pytest.mark.parametrize(
    "fault",
    [
        "nonce",
        "binding",
        "cohort",
        "reporter",
        "cut_term",
        "cut_index",
        "manifest_sha256",
        "replay",
        "leader",
        "missing_peer",
        "wrong_target",
        "premature",
        "bad_term",
        "prefix",
    ],
)
def test_no_submission_on_stale_unbound_or_changed_admission(case, fault):
    h = case
    advance_to(h.turn, "publish")
    if fault in ("nonce", "binding", "cohort", "manifest_sha256"):
        h.damage[fault] = [33] * 32
    elif fault in ("reporter", "cut_term", "cut_index"):
        h.damage[fault] = 42
    elif fault == "replay":
        h.replay = "33" * 32
    elif fault == "leader":
        h.row["leader"] = 5
    elif fault == "missing_peer":
        h.row["live"].pop("6")
    elif fault == "wrong_target":
        h.row["target"] = "33" * 32
    elif fault == "premature":
        h.phase = "rotation_selected"
        h.row["selector"] = "23" * 32
    elif fault == "bad_term":
        h.row["term"] -= 1
    elif fault == "prefix":
        h.row["indexes"]["4"] -= 1
    for _ in range(2):
        with pytest.raises(operations.OperationFailed):
            h.turn()
    assert not h.mutate


@pytest.mark.parametrize(
    "fault", ["phase", "cut_term", "cut_index", "manifest_sha256", "binding"]
)
def test_repeated_publication_is_observation_only(case, fault):
    case.ready()
    case.turn()
    case.phase = "rotation_committed"
    case.turn()
    if fault == "phase":
        case.phase = "rotation_authorized"
    elif fault in ("cut_term", "cut_index"):
        case.damage[fault] = 10
    else:
        case.damage[fault] = [22] * 32
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert len(case.mutate) == 1


@pytest.mark.parametrize(
    "fault", ["cut_term", "cut_index", "manifest_sha256", "selector", "pid", "missing"]
)
def test_cold_rejoin_needs_an_authenticated_stopped_cut(case, fault):
    case.select()
    case.stop()
    row = case.row
    if fault == "pid":
        row["pid"] += 1
    elif fault == "missing":
        row["receipt"] = None
    elif fault in ("cut_term", "cut_index"):
        row["receipt"][fault] += 1
    else:
        row["receipt"][fault] = "31" * 32
    with pytest.raises(operations.OperationFailed):
        case.turn()


@pytest.mark.parametrize(
    "fault", ["selector", "startup", "same_pid", "prefix", "phase", "replay"]
)
def test_old_or_wrong_process_cannot_confirm_recovery(case, fault):
    case.select()
    case.stop()
    case.turn()
    case.restart()
    if fault in ("selector", "startup"):
        case.row[fault] = "34" * 32
    elif fault == "same_pid":
        case.row["pid"] = 101
    elif fault == "prefix":
        case.row["indexes"]["5"] = 17
    elif fault == "phase":
        case.phase = "rotation_committed"
    else:
        case.replay = "34" * 32
    with pytest.raises(operations.OperationFailed):
        case.turn()


def test_rotation_rejects_aliased_authority_backend_and_network_targets(case):
    with pytest.raises(ValueError, match="independent"):
        operations.run(
            case.plan,
            case.checkpoint,
            operator_secret=case.observer,
            adapter=rotation.ManagedReplicaRotationAdapter(case.plan),
        )
    for url in (
        "https://operator.example",
        "http://127.0.0.1:2/p",
        "http://x@127.0.0.1:3",
    ):
        plan = deepcopy(case.plan)
        plan["spec"]["target"]["origin"] = url
        with pytest.raises(ValueError):
            rotation.ManagedReplicaRotationAdapter(plan)
    for backend in ("hot_standby", "local"):
        with pytest.raises(ValueError):
            rotation.ManagedReplicaRotationAdapter(dict(case.plan, backend=backend))


def test_same_reporter_needs_a_fresh_heartbeat(case):
    case.select()
    case.stop()
    case.turn()
    case.restart()
    case.row["live"]["5"] = ["8", 4]
    case.reporter = 8
    with pytest.raises(operations.OperationFailed):
        case.turn()
    case.row["live"]["5"][1] += 1
    assert case.turn()["finished"]


def test_failed_admission_of_armed_slot_cannot_adopt_an_unrelated_cut(case):
    case.ready()
    case.replay = "33" * 32
    with pytest.raises(operations.OperationFailed) as failed:
        case.turn()
    assert failed.value.report["claimed"] and not case.mutate
    case.replay = None
    case.phase = "rotation_selected"
    case.row["selector"] = "22" * 32
    for _ in range(2):
        with pytest.raises(operations.OperationFailed) as retry:
            case.turn()
        assert "rotation predates publication" in str(retry.value.__cause__)
        state = json.loads(case.checkpoint.read_bytes())["state"]
        assert operations._DISPATCH not in state["data"] and not case.mutate


@pytest.mark.parametrize("key", (False, True))
def test_observer_rejects_single_oversize_strings_before_encoding(monkeypatch, key):
    from recovery.operation_observer import _check_response

    def unexpected(*_args, **_kwargs):
        pytest.fail("attempted to encode an oversized response")

    body = {"k" * 4096: 1} if key else {"key": ["v" * 4096]}
    monkeypatch.setattr(json.JSONEncoder, "iterencode", unexpected)
    with pytest.raises(operations.ObservationUnavailable):
        _check_response(body, 2048)


def test_observer_admits_exact_escaped_response_size():
    from recovery.operation_observer import _check_response

    sample = ["0" * 64, {"name": ["雪", "\n", True, 5, None, {}, []]}]
    limit = len(rotation._OBSERVER.seal(b"a" * 32, b"response", sample))
    _check_response(sample, limit)
    with pytest.raises(operations.ObservationUnavailable):
        _check_response(sample, limit - 1)


def test_observer_override_is_bounded_by_turn_and_wire_size(case):
    adapter = rotation.ManagedReplicaRotationAdapter(case.plan)
    ctx = SimpleNamespace(
        phase="validate",
        deadline=time.monotonic() + 3,
        **case.plan["limits"],
        check=lambda: None,
    )
    observer = rotation._OBSERVER
    approved = digest(case.plan)
    size = rotation._LIMIT - len(
        observer.seal(case.secret, b"response", ["0" * 64, ""])
    )
    cutoffs = []

    def sample(length, deadline):
        def reply(challenge):
            cutoffs.append(challenge["deadline"])
            return [digest(challenge), "v" * length]

        return observer.sample(
            adapter,
            ctx,
            rotation._LIMIT,
            approved=approved,
            observe=reply,
            deadline=deadline,
        )

    later = time.monotonic_ns() + 60 * 10**9
    assert sample(size, later) == "v" * size
    assert cutoffs == [int(ctx.deadline * 10**9)]
    with pytest.raises(operations.ObservationUnavailable):
        sample(size + 1, later)
    with pytest.raises(TimeoutError):
        sample(size, time.monotonic_ns() - 1)
    assert len(cutoffs) == 2


def test_oversized_served_observation_cannot_reach_the_mailbox(case):
    observer = rotation._OBSERVER
    output = []
    failures = []

    def record(secret, purpose, body):
        output.append(body[1])
        return observer.seal(secret, purpose, body)

    adapter = rotation.ManagedReplicaRotationAdapter(case.plan)
    with observer.serve(
        case.plan,
        lambda _: "x" * rotation._LIMIT,
        seal=record,
        observation_error=failures.append,
    ):
        with pytest.raises(operations.OperationFailed) as failed:
            operations.run(
                case.plan,
                case.checkpoint,
                operator_secret=case.secret,
                adapter=adapter,
                deadline=time.monotonic() + 4,
            )
    assert output == [None]
    assert len(failures) == 1 and isinstance(
        failures[0], operations.ObservationUnavailable
    )
    assert failed.value.report["error"] == "observation_unavailable"
    assert not case.calls and not list(
        Path(case.plan["spec"]["observer_dir"]).iterdir()
    )


def test_rotation_admission_cannot_expire_while_syncing_dispatch(case, monkeypatch):
    case.ready()
    now = time.monotonic()
    with monkeypatch.context() as patch:

        def slow_sync():
            patch.setattr(time, "monotonic_ns", lambda: int((now + 11) * 1e9))

        after_receipt_sync(patch, "publish", slow_sync, dispatch=True)
        with pytest.raises(operations.OperationFailed) as failed:
            case.turn(deadline=now + 30)
        assert failed.value.report["error"] == "observation_unavailable"
        assert "stale rotation admission" in str(failed.value.__cause__)
    state = json.loads(case.checkpoint.read_bytes())["state"]
    assert operations._DISPATCH not in state["data"] and not case.mutate
    assert case.turn()["phase"] == "publish" and len(case.mutate) == 1


def test_admission_deadline_expiry_rejects_before_dispatch(case, monkeypatch):
    case.ready()
    now = time.monotonic()
    real_request = rotation._request

    def late(*args, **kwargs):
        result = real_request(*args, **kwargs)
        monkeypatch.setattr(time, "monotonic", lambda: now + 12)
        return result

    monkeypatch.setattr(rotation, "_request", late)
    with pytest.raises(operations.OperationFailed):
        case.turn(deadline=now + 1)
    assert not case.mutate


@pytest.fixture
def observer(case):
    from test_operation_voter import LocalCluster

    home = case.state.parent
    target = case.target
    root = home / "initial"
    root.mkdir()
    head = b"AFROOTI1" + (1).to_bytes(4, "little") + b"4" * 16
    (root / "root_identity.checkpoint").write_bytes(
        head + zlib.crc32(head).to_bytes(4, "little")
    )
    # Managed cohorts report Raft status under either catalog backend.
    cluster = LocalCluster("raft", home, SimpleNamespace(root=root, paths=[]))
    cluster.applied = 18
    snapshot = cluster.metadata_snapshots()[0]
    stores = snapshot["stores"]
    snapshot["status"]["metadata_incarnation"] = target["incarnation"]
    for row in stores:
        node = row["store_id"]
        row["reporter_incarnation"] = node + 3
        row["group_statuses"] = [
            dict(row["group_statuses"][0], group_id=28, local_leader=node == 4)
        ]
        (home / f"data-{node}-replicas/group-28/node-{node}").mkdir(parents=True)
    cluster.backend = cluster.data_backend = case.plan["backend"]
    cluster.metadata_work_owner_once = lambda **kw: 0
    cluster.metadata_snapshot_response = lambda i, **kw: SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: snapshot
    )
    cluster.data_api_urls = [f"http://127.0.0.1:{8830 + i}/db/v1" for i in range(3)]
    disk = home / "disk"
    transfer = home / "transfer"
    for path in (disk, transfer):
        path.mkdir()
    config = home / "config.json"
    fields = home / "fields.json"
    for path, keys in (
        (fields, ("old-fields", "next-field")),
        (disk / (target["policy"] + ".json"), ("old-disk", "next-disk")),
        (transfer / (target["policy"] + ".json"), ("provider",)),
    ):
        path.touch(mode=0o600)
        path.write_text(
            json.dumps(
                dict(
                    active=keys[0],
                    keys=[dict(id=name, key=secrets.token_hex(32)) for name in keys],
                )
            )
        )
    config.write_text(
        json.dumps(
            dict(
                storage=dict(
                    local=dict(
                        managed_field_keyring=str(fields),
                        primary_keyring_dir=str(disk),
                        snapshot_keyring_dir=str(transfer),
                    )
                )
            )
        )
    )
    for member in cluster.data_procs:
        member.args = ["server", "--config", str(config)]
    route = dict(
        replicas=[
            dict(
                node_id=row["store_id"],
                store_id=row["store_id"],
                root_incarnation=row["replica_root_incarnation"],
            )
            for row in stores
        ],
        primary_policy=[18] * 16,
        cohort_digest=[19] * 32,
        range=dict(group_id=28, metadata_incarnation=target["incarnation"]),
    )
    approved = rotation.rotation_target(
        cluster,
        route,
        store_id=5,
        sequence=1,
        file_key_id="next-disk",
        field_key_id="next-field",
        deadline=time.monotonic() + 10,
    )
    for k in target.keys() - {"roots_sha256", "keys_sha256"}:
        assert approved[k] == target[k]
    target.update(approved)

    def advance():
        with rotation.serve_rotation_observer(cluster, case.plan):
            return operations.run(
                case.plan,
                case.checkpoint,
                operator_secret=case.secret,
                adapter=rotation.ManagedReplicaRotationAdapter(case.plan),
            )

    return SimpleNamespace(
        cluster=cluster,
        advance=advance,
        stores=stores,
        config=config,
        fields=fields,
        plan=case.plan,
        secret=case.secret,
        state=case.state,
    )


@pytest.mark.parametrize(
    "fault", ["membership", "backend", "endpoint", "material", "leader", "root"]
)
def test_live_mailbox_requires_pinned_keys_and_original_quorum(observer, fault):
    o = observer
    assert o.advance()["phase"] == "prepare"
    if fault == "membership":
        o.stores[0]["group_statuses"][0]["transition_pending"] = True
    elif fault == "backend":
        o.cluster.data_backend = "raft" if o.cluster.backend == "quepaxa" else "quepaxa"
    elif fault == "endpoint":
        o.cluster.data_api_urls[1] = "http://127.0.0.1:56/db/v1"
    elif fault == "material":
        ring = json.loads(o.fields.read_text())
        ring["keys"][1]["key"] = secrets.token_hex(32)
        o.fields.write_text(json.dumps(ring))
    elif fault == "leader":
        o.stores[2]["group_statuses"][0]["local_leader"] = True
    else:
        o.stores[0]["replica_root_incarnation"] = 9
    with pytest.raises(operations.OperationFailed):
        o.advance()


def test_declarative_rotation_through_cli(observer, case):
    o = observer
    plan_path, key_path = (
        o.state.parent / filename for filename in ("plan.json", "controller.key")
    )
    plan_path.write_text(json.dumps(o.plan))
    key_path.touch(mode=0o600)
    key_path.write_bytes(o.secret)
    with rotation.serve_rotation_observer(o.cluster, o.plan):
        report = encryption_operation.run(
            [
                "--controller-secret-file",
                str(key_path),
                "--state-dir",
                str(o.state),
                "--plan",
                str(plan_path),
                "--max-turns",
                "6",
                "advance",
            ]
        )
    assert report["phase"] == "publish" and report["publication_started"]
    assert len(case.mutate) == 1


@pytest.mark.parametrize("relational", [True, False])
@pytest.mark.parametrize(
    "fault", [None, "cut", "physical", "capture", "fence", "field", "changed"]
)
def test_rotated_generation_reopens_with_successor_only(
    tmp_path, monkeypatch, relational, fault
):
    from test_key_dependency import physical_fixture

    report = physical_fixture(relational=relational)
    desc = report["descriptor"]
    replica = tmp_path.resolve() / "group-12345" / "node-7"
    manifest = b"sealed"
    pin = hashlib.sha256(manifest).hexdigest()
    selector = replica / "cohort-selection.afse"
    capture = replica / "cohort-rotation-input" / "capture-1"
    physical = replica / "cohort-rotation" / f"rotation-1-27-8-7-{pin}"
    for path in (capture, physical):
        path.mkdir(parents=True)
        (path / "cohort.manifest").write_bytes(manifest)
    selector.write_bytes(b"selected")
    for name in ("rotation.json", "primary.afe", "projection.afe"):
        (capture / name).write_bytes(b"retained")
    expected = dict(
        group=12345,
        store_id=7,
        sequence=1,
        cohort=desc["cohort"],
        file_id=desc["file_id"],
        file_key_id="disk",
        field_key_id="field",
    )
    for wrapper in report["wrappers"]:
        if wrapper["role"] in (
            "snapshot",
            "consensus_wal",
            "apply_sentinel",
            "apply_group",
        ):
            wrapper["wrapping_key_id"] = "disk"
            wrapper["key_dependency"]["key_reference"] = "disk"
    report.update(
        sha256="9a" * 32,
        files=50,
        wal_ciphers=dict(segments=2, aes256_gcm_records=4),
        manifest_ciphers=dict(
            journals=3,
            checkpoints=3,
            sealed_manifests=0,
            unverified_checkpoints=0,
            links=3,
            aes256_gcm_frames=3,
        ),
        run_ciphers=dict(aes256_gcm_files=2),
    )
    selected = dict(
        sha256="ab" * 32,
        format="raft_cohort_selection",
        phase="selected",
        selection=dict(wrapping_key_id="disk"),
        rotation_sequence=1,
        index=27,
        term=8,
        manifest_sha256=pin,
    )
    captured = dict(sha256="cd" * 32, format="raft_rotation_capture")
    inventory = [
        dict(
            ref="selection",
            path=str(selector),
            format=selected["format"],
            enrollment="dd" * 32,
            sha256=selected["sha256"],
        ),
        dict(
            ref="capture",
            path=str(capture),
            format=captured["format"],
            scope=desc["scope"],
            sha256=captured["sha256"],
        ),
        dict(
            ref="physical",
            path=str(physical),
            format=report["format"],
            descriptor=desc,
            sha256=report["sha256"],
        ),
    ]
    binary = replica / "antfly"
    binary.touch()
    if fault == "cut":
        selected["index"] += 1
    elif fault == "physical":
        report["sha256"] = "5f" * 32
    elif fault == "capture":
        (capture / "cohort.manifest").write_bytes(b"replacement")
    elif fault == "fence":
        selected["phase"] = "fenced"
    elif fault == "field":
        expected["field_key_id"] = "changed"

    cutoff = time.monotonic() + 10

    def verify(command, timeout, *, request, memory_bytes, deadline):
        assert memory_bytes == 2**25
        assert deadline == cutoff and 0 < timeout <= 10
        if command[2] == "verify-raft-cohort-selection":
            return selected
        if command[2] == "verify-raft-rotation-capture":
            return captured
        assert command[2] == "verify-raft-physical-generation"
        assert json.loads(request) == desc
        if fault == "changed":
            selector.write_bytes(b"replaced")
        return report

    monkeypatch.setattr(rotation, "native_report", verify)

    def inspect():
        return rotation._stopped(
            binary,
            replica,
            inventory,
            ("disk", "field", "transfer"),
            expected,
            dict(memory_bytes=2**25, max_bytes=2**28),
            cutoff,
        )

    if fault:
        with pytest.raises(ValueError):
            inspect()
    else:
        verified = inspect()
        assert verified["manifest_sha256"] == pin and verified["cut_index"] == 27


def test_lost_stopped_receipt_recovers_rejoin_instruction(case, monkeypatch):
    from test_operation_managed import LostReply

    case.select()
    case.stop()
    save = operations.Cursor.save

    def lose(cursor, **fields):
        save(cursor, **fields)
        if "stopped" in fields.get("data", {}):
            raise LostReply

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(LostReply):
            case.turn()
    status = case.turn("status")
    assert status["phase"] == "retire" and status["progress"]["stopped_verified"]
    case.restart()
    assert case.turn(expected=status["checkpoint_sha256"])["finished"]
    assert len(case.mutate) == 1


def test_unchanged_submission_retries_only_an_empty_slot(case, monkeypatch):
    case.ready()
    before = rotation._post
    attempts = []

    def lost(target, payload, *args, **kw):
        if not payload["inspect_only"]:
            attempts.append(dict(payload, nonce=None))
            if len(attempts) == 1:
                raise TimeoutError
        return before(target, payload, *args, **kw)

    monkeypatch.setattr(rotation, "_post", lost)
    with pytest.raises(operations.OperationFailed):
        case.turn()
    assert case.turn()["phase"] == "publish"
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert len(case.mutate) == 1
