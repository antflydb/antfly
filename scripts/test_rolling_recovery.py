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

"""Consistency between rolling recovery evidence and pinned checkpoints."""

import hashlib
import json
from copy import deepcopy

import pytest

from recovery.evidence import voter_key_index
from recovery.restart_files import RestartFiles
from recovery.rolling import (
    digest,
    require_continuation,
    require_restart_ready,
    restart_inputs_digest,
    rotation_step,
    voter_rows,
)


ORDER = ["a", "b", "c"]
RECOVERY = {
    "roster": [
        {
            "cluster": "primary",
            "voter": voter,
            "rollout": "rotation-7",
            "scope_id": voter,
            "stores": {voter: "successor"},
        }
        for voter in ORDER
    ],
    "rolling": {
        "primary": {
            "order": ORDER,
            "initial_processes": {v: "old-" + v for v in ORDER},
            "keyrings": {v: ["successor"] for v in ORDER},
            "membership_sha256": digest(ORDER),
            "groups": {"data": {"voters": ORDER, "quorum": 2}},
        }
    },
}


def checkpoint(count, final=False, *, key_index=None):
    if key_index is None:
        key_index = {}
    receipts = [digest(voter) for voter in ORDER[:count]]
    reads = digest("verified") if final else None
    report = digest([receipts, reads])
    step = rotation_step(
        "primary",
        RECOVERY["rolling"]["primary"],
        voter_rows(RECOVERY["roster"], observed=False, rolling=True),
        receipts,
        reads,
        required_keys={("primary", voter): {"successor"} for voter in ORDER},
        key_index_sha256=digest(key_index),
        processes={
            voter: ("new-" if i < count else "old-") + voter
            for i, voter in enumerate(ORDER)
        },
    )
    return {
        "version": 3,
        "retirement_blockers": {"keys": {}, "archive_ciphers": {}},
        "status": "rotation_progress",
        "rotation_sha256": digest(RECOVERY),
        "plan_sha256": digest([RECOVERY, report]),
        "report_sha256": report,
        "voter_key_index": key_index,
        "retained_dependency": False,
        "clusters": {"primary": step},
    }


@pytest.mark.parametrize(
    "source", [{}, dict(retained=True), dict(transfer_role="witness")]
)
def test_resume_reconstructs_all_keys_from_current_inventory(source):
    recovery = deepcopy(RECOVERY)
    recovery["rolling"]["primary"]["keyrings"]["a"].append("historical")
    previous, current = checkpoint(0), checkpoint(1)
    for cut in previous, current:
        cut["voter_key_index"] = {
            "historical": [dict(cluster="primary", voter="a", **source)],
            "successor": [dict(cluster="primary", voter="b")],
        }
    step = previous["clusters"]["primary"]
    step["restart_inputs_sha256"] = restart_inputs_digest(
        "primary", recovery["rolling"]["primary"], digest(previous["voter_key_index"])
    )
    step["expected_available_keys"] = ["historical", "successor"]
    step["required_keys"] = ["historical", "successor"]
    require_continuation(previous, current, recovery)
    step["required_keys"] = ["successor"]
    with pytest.raises(ValueError, match="checkpoint history"):
        require_continuation(previous, current, recovery)


@pytest.mark.parametrize("count", [0, 1, 2, 3])
def test_resume_requires_new_pins_for_restarts_and_final_reads(count):
    previous = checkpoint(count)
    current = checkpoint(3, final=True)
    require_continuation(previous, current, RECOVERY)
    for pin in ("report_sha256", "plan_sha256"):
        stale = deepcopy(previous)
        stale[pin] = current[pin]
        with pytest.raises(ValueError, match="rolling checkpoint"):
            require_continuation(stale, current, RECOVERY)


@pytest.mark.parametrize("voter", ORDER)
def test_resume_rechecks_completed_and_pending_processes(voter):
    previous = checkpoint(1)
    previous["clusters"]["primary"]["expected_processes"][voter] = "unexpected"
    with pytest.raises(ValueError, match="checkpoint history"):
        require_continuation(previous, checkpoint(3, final=True), RECOVERY)


def test_retry_preserves_verified_cut_across_reencoding():
    previous = checkpoint(2)
    current = deepcopy(previous)
    require_continuation(previous, current, RECOVERY)
    current["plan_sha256"] = digest("reformatted plan")
    require_continuation(previous, current, RECOVERY)
    current["report_sha256"] = digest("reformatted voter report")
    require_continuation(previous, current, RECOVERY)


def test_resume_requires_each_rejoin_check_then_all_final_reads():
    for count in range(len(ORDER) + 1):
        previous = checkpoint(count)
        step = previous["clusters"]["primary"]
        if count < len(ORDER):
            required = step["required_rejoin_checks"]
            assert required == ["cold_reopen", "local_read", "quorum_healthy"]
        else:
            required = step["required_local_reads"]
            assert required == ORDER
        required.pop()
        with pytest.raises(ValueError, match="history"):
            require_continuation(previous, checkpoint(3, final=True), RECOVERY)


def test_rotation_checkpoint_worker_exit_after_install(tmp_path):
    import subprocess
    import sys
    from pathlib import Path

    from recovery import rolling

    output = tmp_path / "progress"
    progress = checkpoint(1)
    worker = """
import json, os, sys
from pathlib import Path
from recovery import evidence, rolling

install = evidence._publish_new_checkpoint

def stop_after_install(*args):
    install(*args)
    os._exit(71)

evidence._publish_new_checkpoint = stop_after_install
rolling.publish_checkpoint(Path(sys.argv[1]), json.load(sys.stdin))
"""
    result = subprocess.run(
        [sys.executable, "-c", worker, str(output)],
        cwd=Path(__file__).resolve().parent,
        input=json.dumps(progress).encode(),
        timeout=30,
    )
    assert result.returncode == 71
    assert output.stat().st_nlink == 1
    assert not list(tmp_path.glob(".rotation-*"))
    original = output.stat()
    rolling.publish_checkpoint(output, progress, retry=True)
    assert output.stat().st_ino == original.st_ino
    assert json.loads(output.read_text()) == progress


def test_rotation_checkpoint_rejects_truncated_name(tmp_path):
    from recovery import rolling

    with pytest.raises(ValueError, match="null byte"):
        rolling.publish_checkpoint(tmp_path / "progress\0suffix", checkpoint(1))
    assert not list(tmp_path.iterdir())


def test_rotation_checkpoint_requires_exclusive_rename(tmp_path, monkeypatch):
    import ctypes
    import errno
    from recovery import rolling

    monkeypatch.setattr(ctypes, "CDLL", lambda *a, **kw: object())
    with pytest.raises(OSError) as result:
        rolling.publish_checkpoint(tmp_path / "progress", checkpoint(1))
    assert result.value.errno == errno.ENOTSUP
    assert not list(tmp_path.iterdir())


def test_rotation_checkpoint_concurrent_publisher_keeps_first_cut(tmp_path):
    from recovery import rolling

    output = tmp_path / "progress"

    def publish_first():
        rolling.publish_checkpoint(output, checkpoint(1))

    with pytest.raises(FileExistsError):
        rolling.publish_checkpoint(
            output, checkpoint(2), retry=True, check_current=publish_first
        )
    assert json.loads(output.read_text()) == checkpoint(1)
    assert not list(tmp_path.glob(".rotation-*"))


@pytest.mark.parametrize(
    "fault", ["changed", "perms", "symlink", "alias", "directory", "swap"]
)
def test_retry_rejects_untrusted_or_changed_checkpoint(tmp_path, monkeypatch, fault):
    from recovery import rolling

    output = tmp_path / "checkpoint"
    peer = tmp_path / "other"
    current = checkpoint(1)
    rolling.publish_checkpoint(output, current, retry=True)
    if fault == "changed":
        output.write_bytes(output.read_bytes().replace(b"successor", b"different"))
    elif fault == "perms":
        output.chmod(0o644)
    elif fault == "symlink":
        output.rename(peer)
        output.symlink_to(peer)
    elif fault == "alias":
        peer.hardlink_to(output)
    elif fault == "directory":
        output.unlink()
        output.mkdir()
    elif fault == "swap":
        rolling.publish_checkpoint(peer, checkpoint(2))
        sync = rolling.os.fsync

        def replace(fd):
            sync(fd)
            if peer.exists():
                peer.replace(output)

        monkeypatch.setattr(rolling.os, "fsync", replace)

    with pytest.raises(ValueError, match="checkpoint"):
        rolling.publish_checkpoint(output, current, retry=True)
    assert not list(tmp_path.glob(".rotation-*"))


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize(
    "change",
    ["replace", "replace_and_advance", "redirect", "permissions", "alias", "rewrite"],
)
def test_rotation_checkpoint_must_survive_directory_sync(
    tmp_path, monkeypatch, retry, change
):
    from recovery import rolling

    root = tmp_path / "operator"
    root.mkdir()
    output = root / "progress"
    current = checkpoint(1)
    if retry:
        rolling.publish_checkpoint(output, current)
    peer = tmp_path / "same-progress"
    rolling.publish_checkpoint(peer, current)
    sync = rolling.os.fsync

    def change_publication(fd):
        sync(fd)
        if not rolling.stat.S_ISDIR(rolling.os.fstat(fd).st_mode):
            return
        if change in ("replace", "replace_and_advance"):
            peer.replace(output)
        elif change == "redirect":
            root.rename(tmp_path / "previous")
            root.mkdir()
            peer.replace(output)
        elif change == "permissions":
            output.chmod(0o644)
        elif change == "alias":
            (tmp_path / "alias").hardlink_to(output)
        else:
            output.write_bytes(b"other checkpoint")

    def check_current():
        if change == "replace_and_advance" and not peer.exists():
            raise ValueError(
                "QuePaxa application checkpoint changed during fleet reconciliation"
            )

    monkeypatch.setattr(rolling.os, "fsync", change_publication)
    with pytest.raises(ValueError, match="^checkpoint changed during sync$"):
        rolling.publish_checkpoint(
            output, current, retry=retry, check_current=check_current
        )
    assert output.exists()
    assert not list(tmp_path.rglob(".rotation-*"))


def test_joint_membership_requires_both_majorities_before_advancing():
    from recovery.rolling import check_rolling_recovery, timestamp

    voters = list("abcde")
    outgoing = dict(voters=list("abc"), quorum=2)
    group = dict(voters=list("cde"), quorum=2, outgoing=outgoing)
    pin = dict(
        order=voters,
        membership_sha256=digest(group),
        groups=dict(data=group),
        initial_processes={v: "old-" + v for v in voters},
        keyrings={v: ["new"] for v in voters},
    )
    planned = {
        ("primary", v): dict(rollout="upgrade", scope_id=v, stores={v: "new"})
        for v in voters
    }
    restart = dict(
        membership_sha256=pin["membership_sha256"],
        ready_before=voters,
        ready_after=voters,
        before_process="old-a",
        after_process="new-a",
        processes_before_sha256=digest(pin["initial_processes"]),
        processes_after_sha256=digest(dict(pin["initial_processes"], a="new-a")),
        ready_during=list("bcde"),
        started_at="2026-01-01T00:01:00Z",
        available_keys=["new"],
    )
    row = dict(
        cluster="primary",
        voter="a",
        scope_id="a",
        restart=restart,
        recovered_at="2026-01-01T00:02:00Z",
        cold_reopen=True,
        local_read=True,
        quorum_healthy=True,
    )

    def check():
        return check_rolling_recovery(
            {"primary": pin},
            {},
            planned,
            {("primary", "a"): row},
            {v: ({}, dict(completed_at="2026-01-01T00:00:00Z")) for v in voters},
            ["old"],
            timestamp("2026-01-01T00:03:00Z"),
            key_index={},
            audited_stores={key: row["stores"] for key, row in planned.items()},
            progress=True,
        )

    summary = check()
    assert summary["group_count"] == 1
    step = summary["steps"]["primary"]
    assert step["voter"] == "b" and step["joint_groups"]["data"] == group
    restart["ready_during"] = list("bde")
    with pytest.raises(ValueError, match="lost group quorum"):
        check()
    restart["ready_during"] = list("bc")
    with pytest.raises(ValueError, match="lost group quorum"):
        check()
    restart["ready_during"] = list("bcde")
    outgoing["quorum"] = 1
    with pytest.raises(ValueError, match="invalid quorum"):
        check()
    outgoing["quorum"] = 2
    row["recovered_at"] = "2026-01-01T00:04:00Z"
    with pytest.raises(ValueError, match="out-of-order"):
        check()


@pytest.fixture
def handoff():
    from recovery.rolling import check_rolling_recovery, timestamp

    order = list("abcd")
    old = dict(voters=list("abc"), quorum=2)
    new = dict(voters=list("bcd"), quorum=2)
    catalog = dict(voters=order, quorum=3)
    stages = [
        dict(groups=dict(data=data, catalog=catalog), membership_sha256=digest(data))
        for data in (old, dict(new, outgoing=old), new)
    ]
    pin = dict(
        **stages[0],
        order=order,
        initial_processes={v: "old-" + v for v in order},
        keyrings={v: ["new"] for v in order},
        membership_transitions=[
            dict(deepcopy(stages[i]), after_restarts=i) for i in (1, 2)
        ],
    )
    audited = {
        ("primary", v): {
            v: dict(store_id=v, envelope_sha256=digest(v), wrapping_key_id="new")
        }
        for v in order
    }

    def live_inputs():
        return {
            v: dict(stores=deepcopy(audited["primary", v]), available_keys=["new"])
            for v in order
        }

    processes = pin["initial_processes"].copy()
    planned = {}
    observed = {}
    reports = {}

    def at(second):
        return f"2026-01-01T00:00:{second:02d}Z"

    for i, voter in enumerate(order):
        member = dict(
            cluster="primary",
            voter=voter,
            rollout="rotate",
            scope_id=voter,
            stores={voter: "new"},
        )
        planned["primary", voter] = member
        reports[voter] = ({}, dict(completed_at=at(0)))
        restart = dict(
            membership_sha256=stages[min(i, 2)]["membership_sha256"],
            ready_before=order,
            ready_after=order,
            ready_during=[v for v in order if v != voter],
            started_at=at(10 * i + 2),
            available_keys=["new"],
            before_process=processes[voter],
            after_process="new-" + voter,
        )
        if i in (1, 2):
            restart["transition"] = dict(
                from_membership_sha256=stages[i - 1]["membership_sha256"],
                membership_sha256=restart["membership_sha256"],
                verified_at=at(10 * i + 1),
                ready=order,
                local_reads=order,
                processes=processes.copy(),
                live_inputs=live_inputs(),
            )
        restart["processes_before_sha256"] = digest(processes)
        processes[voter] = restart["after_process"]
        restart["processes_after_sha256"] = digest(processes)
        observed["primary", voter] = dict(
            member,
            restart=restart,
            recovered_at=at(10 * i + 5),
            cold_reopen=True,
            local_read=True,
            quorum_healthy=True,
        )
    final = dict(
        membership_sha256=stages[-1]["membership_sha256"],
        rollout="rotate",
        verified_at=at(40),
        ready=order,
        local_reads=order,
        processes=processes,
        live_inputs=live_inputs(),
    )
    recovery = dict(rolling={"primary": pin}, roster=list(planned.values()))

    def check(count=4, pending=None, key_index=None):
        return check_rolling_recovery(
            recovery["rolling"],
            {"primary": final} if count == 4 else {},
            planned,
            dict(list(observed.items())[:count]),
            reports,
            ["old"],
            timestamp(at(50)),
            audited_stores=audited,
            progress=count != 4,
            pending_transitions=pending,
            key_index=key_index or {},
            record_steps=True,
        )["steps"]["primary"]

    return recovery, observed, final, check, reports


@pytest.mark.parametrize("loss", ["before_retry", "during_inventory"])
@pytest.mark.parametrize("cut", ["before_unlink", "lost_reply"])
def test_retirement_retry_requires_joint_quorum_even_after_unlink(
    handoff, tmp_path, monkeypatch, cut, loss
):
    from recovery import lifecycle
    from test_managed_lifecycle import mock_history_fleet

    recovery, observed, _, verify, _ = handoff
    # Keep a separate catalog majority alive while the outgoing data quorum fails.
    pin = recovery["rolling"]["primary"]
    for stage in (pin, *pin["membership_transitions"]):
        stage["groups"]["catalog"] = dict(voters=list("acd"), quorum=2)
    fleet, _, state, files, removals, left, right = mock_history_fleet(
        tmp_path, monkeypatch, fault="reappear" if cut == "lost_reply" else None
    )
    assert fleet()["cursor"] == 1
    assert fleet()["phase"] == "verifying"
    assert fleet()["phase"] == "verified"

    # Exercise the operator hook alongside the real coordinator/member
    # checks. A durable intent alone never authorizes a later retry.
    advance_offline = lifecycle.advance_offline
    stop = cut == "before_unlink"
    approved = False

    def guarded(*args, **kwargs):
        confirm_intent = kwargs.get("before_reclaim")
        if confirm_intent is not None:

            def approve():
                nonlocal approved
                confirm_intent()
                decision = verify()
                assert decision["next_check"] == "verify_retirement"
                if stop:
                    raise InterruptedError("operator cancelled")
                approved = True

            kwargs["before_reclaim"] = approve
        return advance_offline(*args, **kwargs)

    monkeypatch.setattr(lifecycle, "advance_offline", guarded)
    if stop:
        failure = pytest.raises(InterruptedError, match="operator cancelled")
    else:
        failure = pytest.raises(OSError, match="lost unlink reply")
    with failure:
        fleet("--reclaim")
    stop = False
    paths = [state / "fleet.json", state / "members/0.json"]
    intents = [path.read_bytes() for path in paths]
    assert all(json.loads(intent)["phase"] == "reclaiming" for intent in intents)
    assert files[0].exists() == (cut == "before_unlink")
    calls = int(cut == "lost_reply")
    assert left.reclaim_retired_file.call_count == calls
    with pytest.raises(ValueError, match="before any reclaim intent"):
        fleet("--cancel")

    # The incoming group still has a majority. The outgoing group lost it.
    restart = observed["primary", "b"]["restart"]
    healthy = restart["ready_during"]
    approved = False
    inventory = left.file_inventory.side_effect

    def observe(**kwargs):
        row = inventory(**kwargs)
        # Reopening the active and retained files after approval can wait
        # on storage long enough for the outgoing majority to disappear.
        if approved:
            restart["ready_during"] = ["c", "d"]
        return row

    with monkeypatch.context() as checks:
        if loss == "before_retry":
            restart["ready_during"] = ["c", "d"]
        else:
            checks.setattr(left.file_inventory, "side_effect", observe)
        with pytest.raises(ValueError, match="lost group quorum"):
            fleet("--reclaim")
    assert approved is (loss == "during_inventory")
    assert [path.read_bytes() for path in paths] == intents
    assert left.reclaim_retired_file.call_count == calls
    right.reclaim_retired_file.assert_not_called()

    restart["ready_during"] = healthy
    assert fleet("--reclaim")["cursor"] == 1
    assert removals == files[:1] and files[1].is_file()
    assert fleet("--reclaim")["phase"] == "confirming"
    assert fleet()["phase"] == "complete"
    assert fleet("--verify-phase", "complete")["verified_members"] == 2
    assert removals == files


@pytest.mark.parametrize("role", [{}, dict(transfer_role="primary")])
def test_rotation_checks_last_voter_keys_before_first_restart(handoff, role):
    recovery, _, _, check, _ = handoff
    voter = recovery["rolling"]["primary"]["order"][-1]
    with pytest.raises(ValueError, match="invalid successor keyring for voter"):
        check(
            count=0,
            key_index={
                "snapshot": [
                    dict(cluster="primary", voter=voter, scope_id=voter, **role)
                ]
            },
        )


@pytest.mark.parametrize("boundary", ["before", "after"])
@pytest.mark.parametrize("position", [0, 1, 2, 3])
def test_rotation_rejects_unplanned_peer_restart(handoff, position, boundary):
    recovery, observed, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    processes = pin["initial_processes"].copy()
    rows = list(observed.values())
    for row in rows[: position + int(boundary == "after")]:
        processes[row["voter"]] = row["restart"]["after_process"]
    target = rows[position]
    peer = next(v for v in pin["order"] if v != target["voter"])
    processes[peer] = "unplanned-restart"
    target["restart"][f"processes_{boundary}_sha256"] = digest(processes)
    with pytest.raises(ValueError, match="process roster changed"):
        check(position + 1)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_catalog_inventory_accounts_for_departing_and_incoming_voters(handoff, backend):
    from recovery.replica_roster import LiveReplicaOwners

    recovery, _, _, _, _ = handoff
    pin = recovery["rolling"]["primary"]
    pin["membership_format"] = "catalog-groups-v1"
    for stage in (pin, *pin["membership_transitions"]):
        groups = stage["groups"]
        stage["groups"] = {"17": groups["data"], "18": groups["catalog"]}
    owners = LiveReplicaOwners()
    for node, voter in enumerate(pin["order"], 1):
        member = {"cluster": "primary", "voter": voter, "node_id": node}
        for group in (17, 18):
            owner = (
                f"antfly/data-raft/wal/v1/{node:032x}/{group}/{node}"
                if backend == "raft"
                else f"quepaxa-wal/{'61' * 32}/10/{group}/1/{node}"
            )
            owners.record(member, owner)
    owners.check_catalog_membership(recovery["rolling"])
    data = owners.group_voters["primary"]["17"]
    for missing in ("a", "d"):
        data.remove(missing)
        with pytest.raises(ValueError, match="audited replica groups"):
            owners.check_catalog_membership(recovery["rolling"])
        data.add(missing)


def bind_catalog_groups(handoff):
    """Set a reproducible membership export for the entire operator report."""
    recovery, observed, final, _, _ = handoff
    pin = recovery["rolling"]["primary"]
    pin["membership_format"] = "catalog-groups-v1"
    replacements = {}
    for stage in [pin, *pin["membership_transitions"]]:
        bound = digest(["primary", stage["groups"]])
        replacements[stage["membership_sha256"]] = bound
        stage["membership_sha256"] = bound
    for row in observed.values():
        restart = row["restart"]
        restart["membership_sha256"] = replacements[restart["membership_sha256"]]
        if "transition" in restart:
            transition = restart["transition"]
            for field in ("membership_sha256", "from_membership_sha256"):
                transition[field] = replacements[transition[field]]
    final["membership_sha256"] = replacements[final["membership_sha256"]]
    return pin


def single_shard_handoff(handoff):
    recovery, _, _, _, _ = handoff
    pin = recovery["rolling"]["primary"]
    for stage in [pin, *pin["membership_transitions"]]:
        stage["groups"] = {"17": stage["groups"]["data"]}
    pin["nonvoting"] = ["d"]
    pin["membership_transitions"][1]["nonvoting"] = ["a"]
    return bind_catalog_groups(handoff)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_single_shard_prepositioned_and_retained_replicas(handoff, backend):
    _, observed, _, check, _ = handoff
    from recovery.replica_roster import LiveReplicaOwners

    pin = single_shard_handoff(handoff)
    owners = LiveReplicaOwners()
    for node, voter in enumerate(pin["order"], 1):
        owner = (
            f"antfly/data-raft/wal/v1/{node:032x}/17/{node}"
            if backend == "raft"
            else f"quepaxa-wal/{'61' * 32}/10/17/1/{node}"
        )
        owners.record({"cluster": "primary", "voter": voter, "node_id": node}, owner)
    owners.check_catalog_membership({"primary": pin})
    assert check(0)["nonvoting"] == ["d"]
    joint = check(1, {"primary": observed["primary", "b"]["restart"]["transition"]})
    assert "nonvoting" not in joint
    assert joint["joint_groups"]["17"]["outgoing"]["voters"] == list("abc")
    stable = check(2, {"primary": observed["primary", "c"]["restart"]["transition"]})
    assert stable["nonvoting"] == ["a"]
    assert stable["required_ready"] == list("abcd")
    assert check()["next_check"] == "verify_retirement"


@pytest.mark.parametrize(
    "fault",
    [
        "voting",
        "unknown",
        "empty",
        "duplicate",
        "missing",
        "opaque",
        "unplanned",
        "outgoing",
        "read",
        "quorum",
        "live",
    ],
)
def test_single_shard_handoff_preserves_full_inventory_and_both_majorities(
    handoff, fault
):
    _, observed, final, check, _ = handoff
    pin = single_shard_handoff(handoff)
    joint, stable = pin["membership_transitions"]
    if fault == "voting":
        pin["nonvoting"].append("a")
    elif fault == "unknown":
        stable["nonvoting"].append("e")
    elif fault == "empty":
        joint["nonvoting"] = []
    elif fault == "duplicate":
        stable["nonvoting"].append("a")
    elif fault == "missing":
        del stable["nonvoting"]
    elif fault == "opaque":
        del pin["membership_format"]
    elif fault == "unplanned":
        del pin["membership_transitions"]
    elif fault == "outgoing":
        joint["nonvoting"] = ["a"]
    elif fault == "read":
        final["local_reads"] = list("bcd")
    elif fault == "quorum":
        # Incoming majority without the outgoing majority.
        observed["primary", "b"]["restart"]["ready_during"] = list("cd")
    elif fault == "live":
        del final["live_inputs"]["a"]
    with pytest.raises(ValueError):
        check()


@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "missing_joint",
        "missing_stable",
        "reversed",
        "equal_time",
        "stale",
        "late",
        "wrong_link",
        "wrong_process",
        "missing_read",
        "wrong_ring",
        "wrong_store",
        "extra",
        "wrong_restart",
        "changed_export",
    ],
)
def test_joint_and_stable_handoff_between_restarts(handoff, fault):
    _, observed, _, check, _ = handoff
    pin = single_shard_handoff(handoff)
    joint, stable = pin["membership_transitions"]
    stable["after_restarts"] = 1
    restart = observed["primary", "b"]["restart"]
    first = restart["transition"]
    last = observed["primary", "c"]["restart"].pop("transition")
    first["verified_at"] = "2026-01-01T00:00:11.1Z"
    last["verified_at"] = "2026-01-01T00:00:11.100001Z"
    last["processes"] = first["processes"].copy()
    restart["membership_sha256"] = stable["membership_sha256"]
    chain = restart["transition"] = [first, last]
    if fault == "none":
        step = check(1)
        assert step["from_membership_sha256"] == pin["membership_sha256"]
        assert step["joint_membership_sha256"] == joint["membership_sha256"]
        assert step["membership_sha256"] == stable["membership_sha256"]
        approved = check(1, {"primary": chain})
        assert approved["next_check"] == "before_restart"
        assert approved["nonvoting"] == ["a"]
        assert (
            approved["transition_sha256"]
            == check()["transition_sha256"]
            == {"b": digest(chain)}
        )
        return
    if fault == "missing_joint":
        del chain[0]
    elif fault == "missing_stable":
        chain.pop()
    elif fault == "reversed":
        chain.reverse()
    elif fault == "equal_time":
        first["verified_at"] = last["verified_at"]
    elif fault == "stale":
        first["verified_at"] = "2026-01-01T00:00:05Z"
    elif fault == "late":
        last["verified_at"] = restart["started_at"]
    elif fault == "wrong_link":
        last["from_membership_sha256"] = pin["membership_sha256"]
    elif fault == "wrong_process":
        last["processes"]["b"] = "new-b"
    elif fault == "missing_read":
        first["local_reads"] = list("bcd")
    elif fault == "wrong_ring":
        last["live_inputs"]["a"]["available_keys"].append("old")
    elif fault == "wrong_store":
        first["live_inputs"]["d"]["stores"].clear()
    elif fault == "extra":
        chain.append(last)
    elif fault == "wrong_restart":
        restart["membership_sha256"] = joint["membership_sha256"]
    elif fault == "changed_export":
        joint["groups"]["17"]["voters"].reverse()
        stable["groups"]["17"]["voters"] = list(joint["groups"]["17"]["voters"])
    if fault not in ("late", "wrong_restart"):
        with pytest.raises(ValueError):
            check(1, {"primary": chain})
    with pytest.raises(ValueError):
        check()


@pytest.mark.parametrize(
    "stamp",
    [
        "2026-01-01T00:00:11.1000000Z",
        "2026-01-01T00:00:11.Z",
        "2026-01-01T00:00:11.1+00:00",
        "2026-01-01T00:00:11x1Z",
        "2026-01-01T00:00:11.100000Z",
        "2026-01-01T00:00:11.099999Z",
    ],
)
def test_subsecond_handoff_requires_unambiguous_order(stamp):
    from recovery.rolling import check_transition, handoff_time, timestamp

    proof = dict(
        from_membership_sha256="old",
        membership_sha256="new",
        processes={},
        local_reads=[],
        ready=[],
        live_inputs={},
        verified_at=stamp,
    )
    with pytest.raises(ValueError):
        check_transition(
            proof,
            "old",
            "new",
            {},
            handoff_time("2026-01-01T00:00:11.1Z"),
            timestamp("2026-01-01T00:00:12Z"),
        )


def test_membership_schedule_rejects_permanent_observer(handoff):
    from recovery.rolling import membership_schedule

    pin = single_shard_handoff(handoff)
    for stage in [pin, *pin["membership_transitions"]]:
        stage.setdefault("nonvoting", []).append("e")
    with pytest.raises(ValueError, match="unassigned replica"):
        membership_schedule(pin, set("abcde"), cluster="primary")


@pytest.mark.parametrize("stage_index", [0, 1, 2])
def test_catalog_export_binds_every_stage_before_rotation(handoff, stage_index):
    _, _, _, check, _ = handoff
    pin = bind_catalog_groups(handoff)
    assert check(0)["next_check"] == "before_restart"
    assert check()["next_check"] == "verify_retirement"
    stage = [pin, *pin["membership_transitions"]][stage_index]
    stage["membership_sha256"] = digest(["other-cluster", stage["groups"]])
    with pytest.raises(ValueError, match="membership export"):
        check(0)


def test_catalog_export_rejects_different_group_with_matching_receipts(handoff):
    _, _, _, check, _ = handoff
    pin = bind_catalog_groups(handoff)
    # The changed group still covers every voter and survives every restart.
    # Its export must change even if its quorum and all receipts still match.
    for stage in [pin, *pin["membership_transitions"]]:
        groups = stage["groups"]
        groups["replacement"] = groups.pop("catalog")
    with pytest.raises(ValueError, match="membership export"):
        check()


@pytest.mark.parametrize("unsupported", [None, "", "catalog-groups-v2"])
def test_unknown_membership_format_cannot_revert_to_opaque_pins(handoff, unsupported):
    recovery, _, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    pin["membership_format"] = unsupported
    with pytest.raises(ValueError, match="membership format"):
        check(0)


@pytest.mark.parametrize("count,voter", [(1, "b"), (2, "c")])
@pytest.mark.parametrize(
    "fault",
    [
        "future",
        "stale",
        "wrong_cut",
        "wrong_cluster",
        "missing_read",
        "process",
        "keyring",
        "store",
        "prior",
        "target",
    ],
)
def test_handoff_preflight_rejects_bad_observations(handoff, count, voter, fault):
    _, observed, _, check, _ = handoff
    proof = deepcopy(observed["primary", voter]["restart"]["transition"])
    pending = {"primary": proof}
    if fault == "future":
        proof["verified_at"] = "2026-01-01T00:00:51Z"
    elif fault == "stale":
        proof["verified_at"] = "2026-01-01T00:00:05Z"
    elif fault == "wrong_cut":
        count = 0
    elif fault == "wrong_cluster":
        pending = {"other": proof}
    elif fault == "missing_read":
        proof["local_reads"].remove("a")
    elif fault == "process":
        proof["processes"]["d"] = "unexpected"
    elif fault == "keyring":
        proof["live_inputs"]["d"]["available_keys"].append("old")
    elif fault == "store":
        proof["live_inputs"]["a"]["stores"]["a"]["envelope_sha256"] = digest("other")
    elif fault == "prior":
        proof["from_membership_sha256"] = digest("other")
    elif fault == "target":
        proof["membership_sha256"] = digest("other")
    with pytest.raises(ValueError):
        check(count, pending)


def _handoff_key_index(pin):
    return {
        "new": [
            dict(
                cluster="primary",
                voter=node,
                restart_index=i,
                scope_id=node,
                ref=node,
                store_id=node,
                envelope_sha256=digest(node),
            )
            for i, node in enumerate(pin["order"])
        ]
    }


@pytest.mark.parametrize("count,voter", [(1, "b"), (2, "c")])
def test_live_restart_gate_reconstructs_joint_and_stable_stages(handoff, count, voter):
    from types import SimpleNamespace

    recovery, observed, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    transition = observed["primary", voter]["restart"]["transition"]
    key_index = _handoff_key_index(pin)
    step = check(count, {"primary": transition}, key_index=key_index)
    sample = dict(
        processes=transition["processes"],
        membership_sha256=transition["membership_sha256"],
        ready=transition["ready"],
        keyrings=pin["keyrings"],
    )
    gate = dict(
        voter=voter,
        cluster="primary",
        key_index=key_index,
        restart_files=SimpleNamespace(check=lambda *_: []),
        observe=lambda: sample,
    )
    assert require_restart_ready(step, pin, **gate) == sample
    joint = deepcopy(step.get("joint_groups", {}))
    if joint:
        joint["data"]["outgoing"]["quorum"] = 2.0
        with pytest.raises(ValueError, match="placement stage"):
            require_restart_ready(step | dict(joint_groups=joint), pin, **gate)
    for change in (
        dict(transition_sha256={}),
        dict(required_rejoin_checks=["cold_reopen", "quorum_healthy"]),
        dict(group_quorums=dict(step["group_quorums"], data=2.0)),
        dict(joint_groups={} if count == 1 else {"data": pin["groups"]["data"]}),
        dict(nonvoting=[voter]),
        dict(required_keys=["old"]),
        dict(expected_processes=pin["initial_processes"]),
    ):
        with pytest.raises(ValueError):
            require_restart_ready(step | change, pin, **gate)


@pytest.mark.parametrize(
    "boundary",
    ["start", "scan", "observe", "recheck", "confirm_observation", "confirmation"],
)
def test_restart_cancellation_rechecks_the_live_quorum_on_retry(
    handoff, boundary, monkeypatch
):
    from types import SimpleNamespace

    from recovery import rolling

    recovery, observed, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    proof = observed["primary", "b"]["restart"]["transition"]
    index = _handoff_key_index(pin)
    step = check(1, {"primary": proof}, key_index=index)
    original = deepcopy(step)
    ready = pin["order"].copy()
    events = ["start"]

    def check_current():
        if events[-1] == boundary:
            raise InterruptedError("restart cancelled")

    def scan(*args):
        events.append("scan")
        return []

    def observe():
        events.append(
            "confirm_observation"
            if boundary == "confirm_observation" and "observe" in events
            else "observe"
        )
        if boundary == "confirm_observation" and events[-1] == boundary:
            # A cancelled wait can also return an incomplete quorum.
            return None
        return dict(
            membership_sha256=proof["membership_sha256"],
            processes=proof["processes"],
            ready=ready.copy(),
            keyrings=pin["keyrings"],
        )

    def recheck(files):
        events.append(
            "confirmation" if events.count("observe") == 2 and boundary else "recheck"
        )
        return True

    monkeypatch.setattr(rolling, "current_generations", recheck)

    def attempt():
        return require_restart_ready(
            step,
            pin,
            cluster="primary",
            voter="b",
            key_index=index,
            restart_files=SimpleNamespace(check=scan),
            observe=observe,
            check_current=check_current,
        )

    with pytest.raises(InterruptedError, match="cancelled"):
        attempt()
    assert events[-1] == boundary
    assert step == original

    # The earlier quorum observation cannot be reused after cancellation.
    boundary = None
    ready.remove("d")
    with pytest.raises(ValueError, match="live roster"):
        attempt()
    assert events[-2:] == ["scan", "observe"]
    ready.append("d")
    assert attempt()["ready"] == ready
    assert events[-7:] == [
        "scan",
        "observe",
        "recheck",
        "recheck",
        "observe",
        "recheck",
        "recheck",
    ]
    assert step == original


@pytest.mark.parametrize("boundary", ["files", "approval"])
@pytest.mark.parametrize("changed", ["ready", "processes", "membership", "keyrings"])
def test_live_restart_refreshes_detached_quorum_after_blocking_checks(
    handoff, monkeypatch, boundary, changed
):
    from types import SimpleNamespace
    from recovery import rolling

    recovery, observed, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    proof = observed["primary", "b"]["restart"]["transition"]
    index = _handoff_key_index(pin)
    step = check(1, {"primary": proof}, key_index=index)
    original = deepcopy(step)
    live = deepcopy(
        dict(
            membership_sha256=proof["membership_sha256"],
            processes=proof["processes"],
            ready=pin["order"],
            keyrings=pin["keyrings"],
        )
    )
    baseline = deepcopy(live)
    samples = []

    def observe():
        samples.append(deepcopy(live))
        return samples[-1]

    def change(where):
        if where != boundary or len(samples) != 1 or live != baseline:
            return
        if changed == "ready":
            live["ready"].remove("d")
        elif changed == "processes":
            live["processes"]["a"] = "unexpected-restart"
        elif changed == "membership":
            live["membership_sha256"] = digest("changed")
        else:
            live["keyrings"]["c"] = []

    def recheck(_):
        change("files")
        return True

    monkeypatch.setattr(rolling, "current_generations", recheck)

    def attempt():
        return require_restart_ready(
            step,
            pin,
            cluster="primary",
            voter="b",
            key_index=index,
            restart_files=SimpleNamespace(check=lambda *_: []),
            observe=observe,
            check_current=(lambda: change("approval"))
            if boundary == "approval"
            else None,
        )

    with pytest.raises(ValueError, match="live roster|keyrings"):
        attempt()
    assert samples == [baseline, live]
    assert step == original
    # The same approved step can retry only against fresh observations.
    live = deepcopy(baseline)
    assert attempt() == baseline
    assert len(samples) == 4
    assert step == original


@pytest.mark.parametrize(
    "fault",
    [
        "lost_joint",
        "lost_exit",
        "extra_transition",
        "malformed_handoff",
        "reused_handoff",
        "bad_receipt",
        "reused_receipt",
        "receipt_as_handoff",
        "unresolved",
        "pending_reads",
        "missing_final",
        "premature_final",
    ],
)
def test_stop_after_handoff_requires_complete_restart_history(handoff, fault):
    from unittest.mock import Mock

    recovery, _, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    key_index = _handoff_key_index(pin)
    # Both transitions are behind the next stop. Neither can disappear from
    # the prefix merely because the current group has returned to stable.
    step = check(3, key_index=key_index)
    sample = dict(
        processes=step["expected_processes"],
        membership_sha256=step["membership_sha256"],
        ready=pin["order"],
        keyrings=pin["keyrings"],
    )
    files = Mock()
    files.check.return_value = []
    observe = Mock(return_value=sample)
    gate = dict(
        voter="d",
        cluster="primary",
        key_index=key_index,
        restart_files=files,
        observe=observe,
    )
    assert require_restart_ready(step, pin, **gate) == sample
    files.reset_mock()
    observe.reset_mock()
    transitions = step["transition_sha256"]
    receipts = step["receipt_sha256"]
    if fault == "lost_joint":
        del transitions["b"]
    elif fault == "lost_exit":
        del transitions["c"]
    elif fault == "extra_transition":
        transitions["d"] = digest("future")
    elif fault == "malformed_handoff":
        transitions["b"] = "unverified"
    elif fault == "reused_handoff":
        transitions["c"] = transitions["b"]
    elif fault == "bad_receipt":
        receipts[0] = None
    elif fault == "reused_receipt":
        receipts[2] = receipts[1]
    elif fault == "receipt_as_handoff":
        transitions["b"] = receipts[1]
    elif fault == "unresolved":
        step["from_membership_sha256"] = pin["membership_sha256"]
    elif fault == "pending_reads":
        step["required_live_inputs"] = pin["order"]
    elif fault == "missing_final":
        del step["final_sha256"]
    elif fault == "premature_final":
        step["final_sha256"] = digest("premature")
    with pytest.raises(ValueError, match="history|digest"):
        require_restart_ready(step, pin, **gate)
    files.check.assert_not_called()
    observe.assert_not_called()


def test_resume_across_both_membership_changes(handoff):
    recovery, observed, _, check, _ = handoff

    def cut(count, pending=None):
        result = checkpoint(count)
        result["clusters"]["primary"] = check(count, pending)
        result["rotation_sha256"] = digest(recovery)
        result["plan_sha256"] = result["report_sha256"] = digest(result["clusters"])
        return result

    assert check(0)["next_check"] == "before_restart"
    prior = cut(1)
    step = prior["clusters"]["primary"]
    assert step["next_check"] == "membership_transition"
    assert step["required_local_reads"] == list("abcd")
    assert step["joint_groups"]["data"]["outgoing"]["voters"] == list("abc")
    assert check(2)["from_membership_sha256"] == step["membership_sha256"]
    assert "joint_groups" not in check(2)
    assert check(3)["next_check"] == "before_restart"
    assert check()["next_check"] == "verify_retirement"
    with pytest.raises(ValueError, match="skipped membership"):
        require_continuation(prior, cut(4), recovery)
    for count, voter in [(1, "b"), (2, "c")]:
        proof = observed["primary", voter]["restart"]["transition"]
        approved = cut(count, {"primary": proof})
        step = approved["clusters"]["primary"]
        assert step["next_check"] == "before_restart"
        assert step["transition_sha256"][voter] == digest(proof)
        require_continuation(prior, approved, recovery)
        require_continuation(approved, approved, recovery)
        with pytest.raises(ValueError, match="history"):
            require_continuation(approved, prior, recovery)
        if count == 1:
            with pytest.raises(ValueError, match="skipped membership"):
                require_continuation(approved, cut(4), recovery)
        prior = cut(count + 1)
        require_continuation(approved, prior, recovery)
    require_continuation(prior, cut(4), recovery)
    joint = cut(2)
    observed["primary", "b"]["restart"]["transition"]["verified_at"] = (
        "2026-01-01T00:00:10Z"
    )
    with pytest.raises(ValueError, match="history"):
        require_continuation(joint, cut(4), recovery)


@pytest.mark.parametrize(
    "fault",
    [
        "unbound",
        "omitted",
        "direct",
        "wrong_prior",
        "wrong_incoming",
        "duplicate",
        "early",
        "late",
        "replayed",
        "roster",
        "unfinished",
        "quorum",
        "missing_group",
    ],
)
def test_future_membership_invalid_before_first_restart(handoff, fault):
    recovery, _, _, check, _ = handoff
    pin = recovery["rolling"]["primary"]
    joint, stable = pin["membership_transitions"]
    if fault == "unbound":
        del pin["initial_processes"]
    elif fault == "omitted":
        del pin["keyrings"]
    elif fault == "direct":
        del joint["groups"]["data"]["outgoing"]
    elif fault == "wrong_prior":
        joint["groups"]["data"]["outgoing"]["voters"] = list("abd")
    elif fault == "wrong_incoming":
        stable["groups"]["data"]["voters"] = list("acd")
    elif fault == "duplicate":
        pin["membership_transitions"].append(
            dict(joint, after_restarts=2, membership_sha256=digest("extra"))
        )
        pin["membership_transitions"].append(
            dict(stable, after_restarts=3, membership_sha256=digest("extra-exit"))
        )
    elif fault == "early":
        joint["after_restarts"] = 0
    elif fault == "late":
        stable["after_restarts"] = 4
    elif fault == "replayed":
        stable["membership_sha256"] = pin["membership_sha256"]
    elif fault == "roster":
        stable["groups"]["data"]["voters"] = list("bce")
    elif fault == "unfinished":
        pin["membership_transitions"].pop()
    elif fault == "quorum":
        stable["groups"]["data"]["quorum"] = 1
    elif fault == "missing_group":
        del stable["groups"]["catalog"]
    with pytest.raises(ValueError):
        check(0)


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "unscheduled",
        "from",
        "to",
        "restart",
        "overlap",
        "late",
        "ready",
        "reads",
        "process",
        "final",
    ],
)
def test_membership_handoff_requires_fresh_local_reads(handoff, fault):
    _, observed, final, check, _ = handoff
    restart = observed["primary", "b"]["restart"]
    proof = restart["transition"]
    if fault == "missing":
        del restart["transition"]
    elif fault == "unscheduled":
        observed["primary", "d"]["restart"]["transition"] = proof
    elif fault == "from":
        proof["from_membership_sha256"] = digest("other")
    elif fault == "to":
        proof["membership_sha256"] = digest("other")
    elif fault == "restart":
        restart["membership_sha256"] = proof["from_membership_sha256"]
    elif fault == "overlap":
        proof["verified_at"] = observed["primary", "a"]["recovered_at"]
    elif fault == "late":
        proof["verified_at"] = restart["started_at"]
    elif fault == "ready":
        proof["ready"] = list("bcd")
    elif fault == "reads":
        proof["local_reads"] = list("abc")
    elif fault == "process":
        proof["processes"]["a"] = "old-a"
    elif fault == "final":
        final["membership_sha256"] = proof["from_membership_sha256"]
    with pytest.raises(ValueError):
        check()


def test_pending_voter_must_be_audited_before_first_restart(handoff):
    _, _, _, check, reports = handoff
    reports["d"][1]["completed_at"] = "2026-01-01T00:00:03Z"
    with pytest.raises(ValueError, match="fleet audit"):
        check(1)


@pytest.mark.parametrize("pending", ["same_cluster", "other_cluster"])
@pytest.mark.parametrize(
    "fault",
    [
        "late",
        "future",
        "missing_scope",
        "missing_voter",
        "history_late",
        "history_missing",
        "history_key",
    ],
)
def test_fixed_membership_requires_complete_fleet_audit_before_rotation(pending, fault):
    from recovery.rolling import check_rolling_recovery, timestamp

    voters = list("abc")
    group = dict(voters=voters, quorum=2)
    pin = dict(
        order=voters,
        membership_sha256=digest(group),
        groups=dict(data=group),
        initial_processes={v: "old-" + v for v in voters},
        keyrings={v: ["new"] for v in voters},
    )
    pins = {"primary": pin}
    if pending == "other_cluster":
        pins["secondary"] = pin
    planned = {
        (cluster, voter): dict(
            rollout="rotation", scope_id=cluster + voter, stores={voter: "new"}
        )
        for cluster in pins
        for voter in voters
    }
    audited = {identity: row["stores"] for identity, row in planned.items()}
    reports = {
        row["scope_id"]: ({}, dict(completed_at="2026-01-01T00:01:00Z"))
        for row in planned.values()
    }
    restart = dict(
        membership_sha256=pin["membership_sha256"],
        ready_before=voters,
        ready_after=voters,
        before_process="old-a",
        after_process="new-a",
        processes_before_sha256=digest(pin["initial_processes"]),
        processes_after_sha256=digest(dict(pin["initial_processes"], a="new-a")),
        ready_during=["b", "c"],
        started_at="2026-01-01T00:01:00Z",
        available_keys=["new"],
    )
    row = dict(
        cluster="primary",
        voter="a",
        scope_id="primarya",
        restart=restart,
        recovered_at="2026-01-01T00:02:00Z",
        cold_reopen=True,
        local_read=True,
        quorum_healthy=True,
    )

    identity = ("primary" if pending == "same_cluster" else "secondary", "c")
    history = {}
    if fault.startswith("history_"):
        history["historical"] = [
            dict(
                cluster=identity[0],
                voter=identity[1],
                scope_id="separate",
                retained=True,
            )
        ]
        reports["separate"] = ({}, dict(completed_at="2026-01-01T00:01:00Z"))
        pin["keyrings"]["c"].append("historical")

    def progress(observed):
        return check_rolling_recovery(
            pins,
            {},
            planned,
            observed,
            reports,
            ["old"],
            timestamp("2026-01-01T00:03:00Z"),
            audited_stores=audited,
            key_index=history,
            progress=True,
        )["steps"]

    observed = {("primary", "a"): row}
    assert progress(observed)["primary"]["voter"] == "b"
    scope = "separate" if history else planned[identity]["scope_id"]
    if fault == "history_key":
        pin["keyrings"]["c"].remove("historical")
        with pytest.raises(ValueError, match="successor keyring"):
            progress({})
        return
    fault = {"history_late": "late", "history_missing": "missing_scope"}.get(
        fault, fault
    )
    if fault == "late":
        reports[scope][1]["completed_at"] = "2026-01-01T00:01:01Z"
    elif fault == "future":
        reports[scope][1]["completed_at"] = "2026-01-01T00:03:01Z"
    elif fault == "missing_scope":
        del reports[scope]
    else:
        del audited[identity]
    with pytest.raises(ValueError, match="fleet audit"):
        progress(observed if fault == "late" else {})


@pytest.mark.parametrize("boundary", ["joint", "stable", "final"])
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "departing",
        "pending",
        "envelope",
        "store",
        "key",
        "extra",
        "duplicate",
        "omitted",
    ],
)
def test_live_inventory_at_each_membership_boundary(handoff, boundary, fault):
    _, observed, final, check, _ = handoff
    if boundary == "final":
        proof = final
        count = 4
    else:
        voter, count = ("b", 2) if boundary == "joint" else ("c", 3)
        proof = observed["primary", voter]["restart"]["transition"]
    inputs = proof["live_inputs"]
    if fault == "missing":
        del proof["live_inputs"]
    elif fault == "departing":
        del inputs["a"]
    elif fault == "pending":
        inputs["d"]["stores"].clear()
    elif fault == "envelope":
        inputs["a"]["stores"]["a"]["envelope_sha256"] = digest("different")
    elif fault == "store":
        inputs["d"]["stores"]["d"]["store_id"] = "a"
    elif fault == "key":
        inputs["b"]["stores"]["b"]["wrapping_key_id"] = "old"
    elif fault == "extra":
        inputs["c"]["available_keys"].append("old")
    elif fault == "duplicate":
        inputs["c"]["available_keys"].append("new")
    elif fault == "omitted":
        inputs["a"]["available_keys"].clear()
    with pytest.raises(ValueError):
        check(count)


@pytest.mark.parametrize("managed", [False, True])
@pytest.mark.parametrize("fault", ["replacement", "rewrite", "redirect"])
def test_staging_change_preserves_previous_checkpoint(
    tmp_path, monkeypatch, managed, fault
):
    from recovery import lifecycle, rolling

    root = tmp_path / "operator"
    root.mkdir(mode=0o700)
    output = root / "progress"
    sync = rolling.os.fsync
    directory = rolling.os.open(root, rolling.os.O_RDONLY | rolling.os.O_DIRECTORY)
    if managed:
        output.write_bytes(b"previous")
    previous = lifecycle._generation(output, directory)

    def change_staging(fd):
        sync(fd)
        if rolling.stat.S_ISDIR(rolling.os.fstat(fd).st_mode):
            return
        (staged,) = root.glob(".*-*")
        if fault == "replacement":
            other = root / "other"
            other.write_bytes(staged.read_bytes())
            other.replace(staged)
        elif fault == "rewrite":
            staged.write_bytes(b"changed")
        else:
            root.rename(tmp_path / "detached")
            root.mkdir(mode=0o700)

    monkeypatch.setattr(rolling.os, "fsync", change_staging)
    try:
        with pytest.raises(ValueError, match="checkpoint"):
            if managed:
                lifecycle._save(output, directory, {"cursor": 1}, bytes(32), previous)
            else:
                rolling.publish_checkpoint(output, checkpoint(1))
    finally:
        rolling.os.close(directory)
    original = tmp_path / "detached" if fault == "redirect" else root
    if managed:
        assert (original / "progress").read_bytes() == b"previous"
    else:
        assert not (original / "progress").exists()
    if fault == "replacement":
        assert len(list(original.glob(".*-*"))) == 1


def test_mounted_restore_spool_cannot_supply_live_voter_coverage(tmp_path):
    primary = tmp_path / "table-db" / "directory.key"
    scope = digest("restore")
    spool = (
        tmp_path / f"table-db.restore-source-{scope}.materializing" / "source.spool.key"
    )
    for path in (primary, spool):
        path.parent.mkdir()
        path.write_bytes(path.name.encode())
    envelope = hashlib.sha256(primary.read_bytes()).hexdigest()
    item = dict(
        ref="table",
        format="directory_key",
        owner="a",
        path=str(primary.relative_to(tmp_path)),
        sha256=envelope,
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=[item])))
    mount = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    files = RestartFiles(tmp_path, [mount])
    use = dict(
        cluster="primary",
        voter="a",
        scope_id="local",
        ref="table",
        envelope_sha256=envelope,
    )
    key_index = {
        "spool": [
            dict(
                use,
                restore_scope=scope,
                spool_sha256=hashlib.sha256(spool.read_bytes()).hexdigest(),
            )
        ]
    }
    with pytest.raises(ValueError, match="incomplete live restart inventory"):
        files.check("primary", ["a"], key_index)
    key_index["primary"] = [use]
    assert files.check("primary", ["a"], key_index)


@pytest.mark.parametrize(
    "fault",
    [
        "omitted_retained",
        "omitted_snapshot",
        "omitted_spool",
        "extra_available",
        "incomplete_available",
        "scope",
        "orphan_spool",
        "orphan_snapshot",
        "misordered_peer",
        "missing_live",
        "duplicate_live",
        "reused_scope_ref",
        "reused_store",
        "wrong_retained_role",
        "missing_peer_ring",
        "missing_peer_key",
    ],
)
def test_live_gate_rebuilds_dependencies_before_observing_any_voter(fault):
    from unittest.mock import Mock

    plan = deepcopy(RECOVERY)
    pin = plan["rolling"]["primary"]
    pin["keyrings"]["b"].extend(["retained", "snapshot", "spool", "extra"])
    planned = voter_rows(plan["roster"], observed=False, rolling=True)

    def envelope(name, key):
        return dict(object_id=name, expected_sha256=digest(name), wrapping_key_id=key)

    audited = {v: {v: envelope(v, "successor")} for v in ORDER}
    audited["b"]["b"]["restore_spools"] = {
        digest("source"): dict(wrapping_key_id="spool", sha256=digest("spool"))
    }
    key_index = voter_key_index(
        plan["rolling"],
        planned,
        audited,
        history={("primary", "b"): {("backup", "old"): envelope("old", "retained")}},
        raft_packages={
            ("b", "b"): [
                (
                    "snapshot",
                    dict(
                        backend="raft",
                        transfer_role=role,
                        group=17,
                        snapshot_ref="cut",
                        snapshot_index=27,
                        snapshot_term=2,
                        transfer_scope="21" * 16,
                        package_sha256=digest("package"),
                    ),
                )
                for role in ("envelope", "payload", "primary")
            ]
        },
    )
    # Only the current cluster participates in this stop decision.
    key_index["remote"] = [dict(cluster="other", voter="b")]
    step = rotation_step(
        "primary",
        pin,
        planned,
        [digest("a")],
        None,
        processes={"a": "new-a", "b": "old-b", "c": "old-c"},
        required_keys={
            ("primary", "b"): {"successor", "retained", "snapshot", "spool"}
        },
        key_index_sha256=digest(key_index),
    )
    sample = dict(
        membership_sha256=pin["membership_sha256"],
        processes=step["expected_processes"],
        ready=ORDER,
        keyrings=pin["keyrings"],
    )
    files = Mock()
    files.check.return_value = []
    observe = Mock(return_value=sample)
    gate = dict(
        cluster="primary",
        voter="b",
        key_index=key_index,
        restart_files=files,
        observe=observe,
    )
    assert require_restart_ready(step, pin, **gate) == sample
    files.reset_mock()
    observe.reset_mock()
    if fault.startswith("omitted_"):
        step["required_keys"].remove(fault.removeprefix("omitted_"))
    elif fault == "incomplete_available":
        step["expected_available_keys"].remove("extra")
    elif fault == "extra_available":
        step["required_keys"].append("extra")
        step["required_keys"].sort()
    elif fault == "scope":
        step["scope_id"] = "a"
    elif fault.startswith("orphan_"):
        key_index[fault.removeprefix("orphan_")][0]["store_id"] = "unrelated"
    elif fault == "misordered_peer":
        key_index["successor"][-1]["restart_index"] = 0
    elif fault == "missing_live":
        key_index["successor"].pop(1)
    elif fault == "duplicate_live":
        key_index["successor"].append(key_index["successor"][0])
    elif fault == "reused_scope_ref":
        key_index["successor"][2].update(scope_id="a", ref="a")
    elif fault == "reused_store":
        key_index["successor"][2]["store_id"] = "a"
    elif fault == "wrong_retained_role":
        key_index["retained"][0]["retained"] = 1
    elif fault == "missing_peer_ring":
        del pin["keyrings"]["c"]
    elif fault == "missing_peer_key":
        pin["keyrings"]["c"] = ["another"]
    # Recompute the commitment so this exercises reconciliation independently
    # of the existing digest check.
    step["restart_inputs_sha256"] = restart_inputs_digest(
        "primary", pin, digest(key_index)
    )
    with pytest.raises(ValueError):
        require_restart_ready(step, pin, **gate)
    files.check.assert_not_called()
    observe.assert_not_called()


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "cross_cut",
        "package",
        "role",
        "mixed_spool",
        "conflicting_generation",
        "foreign_backend",
        "lost_optional_role",
        "empty_package",
        "zero_package",
    ],
)
def test_live_gate_reconciles_shared_transfer_roles_before_stop(backend, fault):
    from unittest.mock import Mock

    pin = RECOVERY["rolling"]["primary"]
    # Every required role shares one wrapping key. Checking the key set
    # alone cannot distinguish a complete recovery plan from a partial cut.
    uses = [
        dict(
            cluster="primary",
            voter=node,
            restart_index=i,
            scope_id=node,
            ref=node,
            store_id=node,
            envelope_sha256=digest(node),
        )
        for i, node in enumerate(ORDER)
    ]
    package = dict(
        uses[-1],
        backend=backend,
        group=17,
        snapshot_index=27,
        transfer_scope="21" * 16,
        package_sha256=digest("package"),
    )
    roles = ["payload", "primary", "frozen", "witness"]
    if backend == "raft":
        package.update(snapshot_ref="cut", snapshot_term=2)
        roles.append("envelope")
        # Another valid snapshot on this WAL is a distinct role set.
        uses.extend(
            dict(
                package,
                snapshot_ref="prior",
                snapshot_index=23,
                package_sha256=digest("prior"),
                transfer_role=role,
            )
            for role in roles
        )
    else:
        package.update(generation_id="81" * 16, selector_sha256=digest("selector"))
    uses.extend(dict(package, transfer_role=role) for role in roles)
    index = {"successor": uses}
    files = Mock()
    files.check.return_value = []

    def check(step=None):
        if step is None:
            step = checkpoint(0, key_index=index)["clusters"]["primary"]
        sample = dict(
            membership_sha256=pin["membership_sha256"],
            processes=step["expected_processes"],
            ready=ORDER,
            keyrings=pin["keyrings"],
        )
        return require_restart_ready(
            step,
            pin,
            voter="a",
            cluster="primary",
            key_index=index,
            restart_files=files,
            observe=lambda: sample,
        )

    check()
    files.reset_mock()
    if fault == "lost_optional_role":
        # An optional store can only be distinguished from an absent one
        # by the trusted plan's commitment to the entire original index.
        approved = checkpoint(0, key_index=index)["clusters"]["primary"]
        uses.remove(
            next(row for row in reversed(uses) if row.get("transfer_role") == "frozen")
        )
        with pytest.raises(ValueError, match="restart decision"):
            check(approved)
        files.check.assert_not_called()
        return
    row = uses[-1]
    if fault in ("empty_package", "zero_package"):
        for use in uses:
            if use.get("snapshot_index") == package["snapshot_index"]:
                use["package_sha256"] = (
                    hashlib.sha256(b"").hexdigest()
                    if fault == "empty_package"
                    else "0" * 64
                )
    elif fault == "missing":
        uses.pop()
    elif fault == "duplicate":
        uses.append(dict(row))
    elif fault == "cross_cut":
        row["snapshot_index"] += 1
    elif fault == "package":
        row["package_sha256"] = digest("different")
    elif fault == "role":
        row["transfer_role"] = "unknown"
    elif fault == "mixed_spool":
        row.update(restore_scope=digest("restore"), spool_sha256=digest("spool"))
    elif fault == "conflicting_generation":
        if backend == "raft":
            row["snapshot_term"] += 1
        else:
            row["selector_sha256"] = digest("other")
    elif fault == "foreign_backend":
        row["backend"] = "raft" if backend == "quepaxa" else "quepaxa"
    with pytest.raises(ValueError, match="snapshot"):
        check()
    files.check.assert_not_called()


@pytest.mark.parametrize(
    "fault",
    [
        "peer",
        "ready",
        "membership",
        "voter",
        "handoff",
        "extra_key",
        "missing_ring",
        "duplicate",
        "peer_envelope",
        "missing_peer",
        "changed_inventory",
        "changed_peer_key",
        "changed_peer_plan",
        "partial_ready_decision",
        "skipped_restart",
        "stale_process",
        "wrong_quorum",
        "decision_changed_while_sampling",
        "plan_changed_while_sampling",
        "index_changed_while_sampling",
        "missing_commitment",
        "changed_during_observation",
        "changed_during_hash",
        "ready_changed_during_recheck",
        "plan_changed_during_recheck",
        "peer_replaced_during_approval",
        "incomplete_sample",
    ],
)
def test_live_restart_gate_rechecks_peers_before_stop(fault, tmp_path, monkeypatch):
    copies, uses = [], []
    for voter in ORDER:
        path = tmp_path / voter / "directory.key"
        path.parent.mkdir()
        path.write_text(voter)
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
        copies.append(
            dict(
                ref=voter,
                format="directory_key",
                owner=voter,
                path=str(path.relative_to(tmp_path)),
                sha256=sha,
            )
        )
        uses.append(
            dict(
                cluster="primary",
                voter=voter,
                scope_id="local",
                restart_index=ORDER.index(voter),
                store_id=voter,
                ref=voter,
                envelope_sha256=sha,
            )
        )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    key_index = {"successor": uses}
    step = checkpoint(1, key_index=key_index)["clusters"]["primary"]
    step["scope_id"] = "local"
    pin = deepcopy(RECOVERY["rolling"]["primary"])
    live = dict(
        membership_sha256=pin["membership_sha256"],
        processes=step["expected_processes"].copy(),
        ready=ORDER.copy(),
        keyrings=deepcopy(pin["keyrings"]),
    )
    gate = dict(
        voter="b",
        cluster="primary",
        key_index=key_index,
        restart_files=RestartFiles(tmp_path, [scope]),
        observe=lambda: deepcopy(live),
    )
    receipt = require_restart_ready(step, pin, **(gate | {"observe": lambda: live}))
    assert receipt == live
    live["keyrings"]["c"].append("later")
    assert "later" not in receipt["keyrings"]["c"]
    live["keyrings"]["c"].pop()
    if fault == "peer":
        live["processes"]["a"] = "unexpected"
    elif fault == "ready":
        live["ready"].remove("c")
    elif fault == "membership":
        live["membership_sha256"] = digest(ORDER[:2])
    elif fault == "voter":
        gate["voter"] = "c"
    elif fault == "handoff":
        step["next_check"] = "membership_transition"
    elif fault == "extra_key":
        live["keyrings"]["a"].append("retired")
    elif fault == "missing_ring":
        del live["keyrings"]["c"]
    elif fault == "duplicate":
        live["keyrings"]["c"].append("successor")
    elif fault == "peer_envelope":
        (tmp_path / "c" / "directory.key").write_text("x")
    elif fault == "missing_peer":
        uses.pop()
    elif fault == "changed_inventory":
        inventory.write_bytes(b"{}")
    elif fault == "changed_peer_key":
        # Keep every physical file and voter present, but change its key assignment.
        key_index["other"] = [uses.pop()]
    elif fault == "partial_ready_decision":
        step["required_ready"] = live["ready"] = ["a", "b"]
    elif fault == "skipped_restart":
        step["completed"] = []
        step["receipt_sha256"] = []
    elif fault == "stale_process":
        step["expected_processes"]["b"] = live["processes"]["b"] = "replacement"
    elif fault == "wrong_quorum":
        step["group_quorums"]["data"] = 1
    elif fault.endswith("_while_sampling"):

        def change_inputs():
            if fault == "decision_changed_while_sampling":
                step["next_check"] = "membership_transition"
            elif fault == "plan_changed_while_sampling":
                pin["keyrings"]["c"].append("changed")
                live["keyrings"]["c"].append("changed")
            else:
                key_index["unavailable"] = [uses.pop()]
            return live

        gate["observe"] = change_inputs
    elif fault == "changed_peer_plan":
        # Observations agree with a different plan, not the one that issued this step.
        pin["keyrings"]["a"].append("other")
        live["keyrings"]["a"].append("other")
    elif fault == "missing_commitment":
        del step["restart_inputs_sha256"]
    elif fault == "changed_during_observation":

        def replace_file():
            path = tmp_path / "c" / "directory.key"
            replacement = tmp_path / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            return live

        gate["observe"] = replace_file
    elif fault == "changed_during_hash":
        check = gate["restart_files"].check

        def changed(*args):
            pins = check(*args)
            live["processes"]["a"] = "new-process"
            return pins

        gate["restart_files"].check = changed
    elif fault == "peer_replaced_during_approval":
        observed = False

        def observe():
            nonlocal observed
            observed = True
            return live

        def refresh_approval():
            if observed:
                path = tmp_path / "c" / "directory.key"
                replacement = tmp_path / "replacement"
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)

        gate.update(observe=observe, check_current=refresh_approval)
    elif fault.endswith("_during_recheck"):
        from recovery import rolling

        def refresh(files):
            if fault == "ready_changed_during_recheck":
                live["ready"].remove("c")
            else:
                pin["keyrings"]["c"].append("changed")
            return True

        gate["observe"] = lambda: live
        monkeypatch.setattr(rolling, "current_generations", refresh)
    elif fault == "incomplete_sample":
        del live["keyrings"]
    with pytest.raises(ValueError):
        require_restart_ready(step, pin, **gate)


@pytest.mark.parametrize(
    "fault",
    [
        "outage",
        "missing_snapshot",
        "wrong_store",
        "draining",
        "learner",
        "wrong_peer",
        "duplicate_peer",
        "boolean_peer",
        "missing_generation",
        "missing_report_generation",
        "missing_status",
        "missing_incarnation",
        "different_incarnation",
        "other_cluster",
        "different_incarnation_pending",
        "previous_generation",
        "catalog_disagreement",
        "oversized_generation",
        "boolean_generation",
        "stale_and_pending",
        "placement",
        "report",
        "duplicate",
        "joint",
        "pending",
        "missing_group",
        "wrong_group",
        "wrong_quorum",
        "unknown_node",
        "alias",
        "unknown_voter",
        "empty",
        "changed_fingerprint",
        "conflicting_and_missing",
        "complementary_samples",
        "wrong_node",
        "duplicate_store",
        "wrong_backend",
        "missing_index",
        "lag",
    ],
)
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_live_export_checks_all_metadata_replicas(fault, backend):
    from recovery.replica_roster import (
        VoterReportsPending,
        stable_catalog_membership,
        stable_catalog_placements,
        stable_catalog_sample,
        check_placement_sample,
        placement_digest,
    )

    voters = [104, 101, 102]
    groups = {"17": dict(voters=list(map(str, voters)), quorum=2)}
    report = dict(
        group_id=17,
        local_voter=True,
        voter_set_known=True,
        joint_consensus=False,
        transition_pending=False,
        raft_applied_index=8,
        raft_membership_index=7,
        voter_count=3,
        voter_set_fingerprint=list(
            bytes.fromhex(
                "c95ccb1ae75c96f28e30de53be8cf686c644067e6b8e476edba56c8a2089420b"
            )
        ),
    )
    if backend == "quepaxa":
        report.update(
            raft_applied_index=0,
            raft_membership_index=0,
            raft_term=0,
            local_leader=False,
        )
    snapshot = dict(
        status={"metadata_incarnation": "prod"},
        stores=[
            dict(store_id=v, group_statuses=[dict(report, relocation_generation=i)])
            for i, v in enumerate(voters)
        ],
        placement_intents=[
            dict(
                record=dict(group_id=17, local_node_id=v),
                store_id=v,
                peer_node_ids=voters[::-1],
                learner_node_ids=[],
                serving_state="serving",
                relocation_generation=i,
            )
            for i, v in enumerate(voters)
        ],
    )
    snapshots = [deepcopy(snapshot), snapshot]
    snapshots[0]["stores"].reverse()
    if backend == "raft":
        snapshots[0]["stores"][0]["group_statuses"][0]["raft_applied_index"] = 10
        snapshot["stores"][0]["group_statuses"][0]["raft_applied_index"] = 9

    assert stable_catalog_membership(
        "prod", groups, snapshots, backend=backend
    ) == digest(["prod", groups])
    observed = stable_catalog_placements("prod", groups, snapshots, backend=backend)
    assert observed == {
        "backend": backend,
        "generations": {"17": {"104": 0, "101": 1, "102": 2}},
    }
    assert placement_digest("prod", groups, observed) == digest(
        ["catalog-placements-v1", "prod", groups, observed]
    )
    placement, sample = stable_catalog_sample(
        "prod", groups, snapshots, backend=backend
    )
    assert placement == observed
    positions = check_placement_sample(
        sample, {"groups": groups, "placement": placement}
    )
    assert positions.applied == {
        ("17", str(node)): 8 if backend == "raft" else 0 for node in voters
    }
    if fault == "outage":
        from recovery.replica_roster import check_restart_cut

        stage = {"groups": groups, "placement": placement}
        captures = deepcopy(snapshots)
        # One endpoint still has the stopped voter's cached heartbeat.
        captures[1]["stores"].pop(0)
        during, rows = stable_catalog_sample(
            "prod", groups, captures, backend=backend, offline=104
        )
        assert during == placement and set(rows["17"]) == {"101", "102"}
        assert check_restart_cut(positions, rows, positions, stage, "104") == (
            {"17": 8} if backend == "raft" else {}
        )
        with pytest.raises(ValueError, match="placement majority"):
            check_restart_cut(positions, rows, positions, stage, "104", ready={"101"})
        for node in (True, "104", 103):
            with pytest.raises(ValueError, match="stopped placement voter"):
                stable_catalog_sample(
                    "prod", groups, captures, backend=backend, offline=node
                )
        captures[1]["stores"].pop()
        with pytest.raises(VoterReportsPending):
            stable_catalog_sample(
                "prod", groups, captures, backend=backend, offline=104
            )
        captures[1]["placement_intents"].pop(0)
        with pytest.raises(ValueError, match="planned membership"):
            stable_catalog_sample(
                "prod", groups, captures, backend=backend, offline=104
            )
        return

    status = snapshot["stores"][0]["group_statuses"][0]
    intent = snapshot["placement_intents"][0]
    if fault == "wrong_store":
        intent["store_id"] = 101
    elif fault == "draining":
        intent["serving_state"] = "draining"
    elif fault == "learner":
        intent["learner_node_ids"] = [107]
    elif fault == "wrong_peer":
        intent["peer_node_ids"][0] = 107
    elif fault == "duplicate_peer":
        intent["peer_node_ids"].append(101)
    elif fault == "boolean_peer":
        intent["peer_node_ids"][0] = True
    elif fault == "missing_generation":
        del intent["relocation_generation"]
    elif fault == "missing_status":
        del snapshot["status"]
    elif fault == "missing_incarnation":
        del snapshot["status"]["metadata_incarnation"]
    elif fault in {"different_incarnation", "different_incarnation_pending"}:
        snapshot["status"]["metadata_incarnation"] = "other"
        if fault == "different_incarnation_pending":
            snapshots[0]["stores"][0]["group_statuses"].clear()
    elif fault == "other_cluster":
        for view in snapshots:
            view["status"]["metadata_incarnation"] = "other"
    elif fault == "missing_report_generation":
        del status["relocation_generation"]
    elif fault in {"previous_generation", "stale_and_pending"}:
        for view in snapshots:
            view["placement_intents"][0]["relocation_generation"] = 5
        snapshots[0]["stores"][-1]["group_statuses"][0]["relocation_generation"] = 5
        if fault == "stale_and_pending":
            snapshots[0]["stores"][0]["group_statuses"].clear()
    elif fault == "catalog_disagreement":
        intent["relocation_generation"] = status["relocation_generation"] = 1
    elif fault == "oversized_generation":
        for view in snapshots:
            view["placement_intents"][0]["relocation_generation"] = 2**64
    elif fault == "boolean_generation":
        status["relocation_generation"] = False
    elif fault == "missing_snapshot":
        snapshots[-1] = None
    elif fault == "placement":
        snapshot["placement_intents"].pop()
    elif fault == "report":
        snapshot["stores"].pop()
    elif fault == "duplicate":
        snapshot["placement_intents"].append(snapshot["placement_intents"][0])
    elif fault == "joint":
        status["joint_consensus"] = True
    elif fault == "pending":
        status["transition_pending"] = True
    elif fault == "missing_group":
        groups["18"] = deepcopy(groups["17"])
    elif fault == "wrong_group":
        groups["18"] = groups.pop("17")
    elif fault == "wrong_quorum":
        groups["17"]["quorum"] = 1
    elif fault == "unknown_node":
        snapshot["placement_intents"][0]["record"]["local_node_id"] = 100
    elif fault == "alias":
        groups["17"]["voters"][0] = "0104"
    elif fault == "unknown_voter":
        groups["17"]["voters"][0] = "105"
    elif fault == "empty":
        snapshots.clear()
    elif fault == "changed_fingerprint":
        status["voter_set_fingerprint"][0] ^= 1
    elif fault == "conflicting_and_missing":
        snapshots[0]["stores"][0]["group_statuses"].clear()
        status["voter_set_fingerprint"][0] ^= 1
    elif fault == "complementary_samples":
        snapshots[0]["stores"][0]["group_statuses"].clear()
        snapshot["stores"][0]["group_statuses"].clear()
    elif fault == "wrong_node":
        snapshot["stores"][0]["node_id"] = 105
    elif fault == "duplicate_store":
        snapshot["stores"].append({"store_id": voters[0]})
    elif fault == "wrong_backend":
        backend = "quepaxa" if backend == "raft" else "raft"
    elif fault == "missing_index":
        del status["raft_membership_index"]
    elif fault == "lag":
        status["raft_applied_index"] = 6
    with pytest.raises(ValueError) as failure:
        stable_catalog_membership("prod", groups, snapshots, backend=backend)
    assert isinstance(failure.value, VoterReportsPending) == (
        fault in {"report", "complementary_samples"}
    )


def test_placement_generations_are_scoped_to_group_and_voter():
    from recovery.replica_roster import placement_digest

    cluster = "tenant-a-incarnation-9"
    groups = {
        group: {"voters": ["4", "5", "6"], "quorum": 2}
        for group in ("9223372036854775809", "7")
    }
    generations = {
        "7": {"5": 1, "6": 0, "4": 0},
        "9223372036854775809": {"4": 0, "5": 0, "6": 2},
    }
    placement = {"backend": "quepaxa", "generations": generations}
    # Independent wire example in docs/reference/s3-storage.md.
    expected = "64a99e10d5578a593e1e7abe7b383ee36adca22eaa999039986d2ad74d54ec8b"
    assert placement_digest(cluster, groups, placement) == expected
    generations["7"], generations["9223372036854775809"] = (
        generations["9223372036854775809"],
        generations["7"],
    )
    assert placement_digest(cluster, groups, placement) != expected
    del generations["7"]
    with pytest.raises(ValueError, match="placement inventory"):
        placement_digest(cluster, groups, placement)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "backend",
        "missing_stage",
        "continuing",
        "lost_incoming",
        "lost_outgoing",
        "changed_incoming",
        "unrelated",
        "return_same",
        "return_older",
        "extra",
        "boolean",
        "bad_quorum",
        "wrong_format",
    ],
)
def test_placement_schedule_checks_future_generations_before_restart(backend, fault):
    from recovery.rolling import membership_schedule
    from recovery.replica_roster import PLACEMENT_FORMAT

    original = dict(voters=["1", "2", "3"], quorum=2)
    replacement = dict(voters=["2", "3", "4"], quorum=2)
    fixed = dict(voters=["1", "2", "3", "4"], quorum=3)
    stages = []
    for i, (config, members) in enumerate(
        [
            (original, {"1": 0, "2": 2, "3": 3}),
            (dict(replacement, outgoing=original), {"1": 5, "2": 2, "3": 3, "4": 4}),
            (replacement, {"2": 2, "3": 3, "4": 4}),
            (dict(original, outgoing=replacement), {"1": 6, "2": 2, "3": 3, "4": 4}),
            (original, {"1": 6, "2": 2, "3": 3}),
        ]
    ):
        stages.append(
            dict(
                groups={"17": deepcopy(config), "23": deepcopy(fixed)},
                placement=dict(
                    backend=backend,
                    generations={"17": members, "23": {v: 0 for v in fixed["voters"]}},
                ),
            )
        )
        if i:
            stages[-1]["after_restarts"] = (i + 1) // 2
    pin, first, stable, second, final = stages
    pin.update(
        membership_format=PLACEMENT_FORMAT,
        membership_transitions=stages[1:],
        initial_processes={},
        keyrings={},
    )
    joint = first["placement"]["generations"]["17"]
    if fault == "backend":
        first["placement"]["backend"] = "raft" if backend == "quepaxa" else "quepaxa"
    elif fault == "continuing":
        joint["2"] += 1
    elif fault == "lost_incoming":
        del joint["4"]
    elif fault == "lost_outgoing":
        del joint["1"]
    elif fault == "changed_incoming":
        stable["placement"]["generations"]["17"]["4"] += 1
    elif fault == "unrelated":
        second["placement"]["generations"]["23"]["4"] += 1
    elif fault in {"return_same", "return_older"}:
        for stage in (second, final):
            stage["placement"]["generations"]["17"]["1"] = (
                5 if fault == "return_same" else 4
            )
    elif fault == "extra":
        stable["placement"]["generations"]["17"]["1"] = 5
    elif fault == "boolean":
        joint["1"] = True
    elif fault == "bad_quorum":
        first["groups"]["17"]["outgoing"]["quorum"] = 1
    elif fault == "wrong_format":
        pin["membership_format"] = "catalog-groups-v1"
    for stage in stages:
        stage["membership_sha256"] = digest(
            [PLACEMENT_FORMAT, "prod", stage["groups"], stage["placement"]]
        )
    if fault == "missing_stage":
        del second["placement"]

    def validate():
        membership_schedule(pin, set(fixed["voters"]), cluster="prod")

    if fault == "none":
        validate()
    else:
        with pytest.raises(ValueError):
            validate()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_catalog",
        "missing_identity",
        "foreign_catalog",
        "foreign_cluster",
        "conflicting_generation",
        "missing_member",
        "duplicate_member",
        "unknown_peer",
        "duplicate_peer",
        "serving_replacement",
        "undrained",
        "wrong_store",
        "learner",
        "missing_generation",
        "invalid_group",
        "wrong_direction",
        "boolean_node",
    ],
)
def test_raft_pending_bootstrap_agrees_before_catalog_restart(fault):
    from recovery.replica_roster import raft_bootstrap_placement

    snapshot = dict(
        status=dict(metadata_incarnation="approved"),
        placement_intents=[
            dict(
                record=dict(local_node_id=n, group_id=91),
                store_id=n,
                serving_state={6: "draining", 7: "bootstrapping"}.get(n, "serving"),
                peer_node_ids=[4, 5, 6, 7],
                learner_node_ids=[],
                relocation_generation=n - 4,
            )
            for n in (4, 5, 6, 7)
        ],
    )
    records = {str(v): deepcopy(snapshot) for v in (1, 2, 3)}
    rows = records["2"]["placement_intents"]
    incoming = rows[-1]
    outgoing = rows[-2]
    old, new = [4, 5, 6], [4, 5, 7]
    if fault == "missing_catalog":
        del records["3"]
    elif fault == "missing_identity":
        del records["2"]["status"]
    elif fault == "foreign_catalog":
        records["2"]["status"]["metadata_incarnation"] = "other"
    elif fault == "foreign_cluster":
        for record in records.values():
            record["status"]["metadata_incarnation"] = "other"
    elif fault == "conflicting_generation":
        incoming["relocation_generation"] += 1
    elif fault == "missing_member":
        rows.pop()
    elif fault == "duplicate_member":
        rows.append(incoming)
    elif fault == "unknown_peer":
        incoming["peer_node_ids"][-1] = 8
    elif fault == "duplicate_peer":
        incoming["peer_node_ids"].append(7)
    elif fault == "serving_replacement":
        incoming["serving_state"] = "serving"
    elif fault == "undrained":
        outgoing["serving_state"] = "serving"
    elif fault == "wrong_store":
        incoming["store_id"] = 6
    elif fault == "learner":
        outgoing["learner_node_ids"] = [7]
    elif fault == "missing_generation":
        del incoming["relocation_generation"]
    elif fault == "invalid_group":
        incoming["record"]["group_id"] = True
    elif fault == "wrong_direction":
        old, new = new, old
    elif fault == "boolean_node":
        incoming["record"]["local_node_id"] = True
    rows.reverse()
    incoming["peer_node_ids"].reverse()

    def observe():
        return raft_bootstrap_placement(
            records,
            [1, 2, 3],
            cluster="approved",
            group=91,
            predecessor=old,
            successor=new,
        )

    if fault:
        with pytest.raises(ValueError):
            observe()
    else:
        assert observe() == {4: 0, 5: 1, 6: 2, 7: 3}


def _raft_placement_capture():
    old = dict(voters=["1", "2", "3"], quorum=2)
    stage = dict(
        groups={"17": dict(voters=["2", "3", "4"], quorum=2, outgoing=old), "23": old},
        placement=dict(
            backend="raft",
            generations={
                "17": {"1": 0, "2": 0, "3": 2, "4": 9},
                "23": {"1": 1, "2": 1, "3": 0},
            },
        ),
    )
    rows = [
        dict(
            group_id=int(name),
            node_id=int(node),
            relocation_generation=generation,
            voters=[2, 3, 4] if name == "17" else [1, 2, 3],
            outgoing=[1, 2, 3] if name == "17" else [],
            membership_index=int(name),
            applied_index=int(name) + int(node) - 1,
        )
        for name, generations in stage["placement"]["generations"].items()
        for node, generation in generations.items()
    ]
    return stage, rows


def test_raft_placement_uses_each_voters_applied_configuration():
    from recovery.replica_roster import raft_committed_placements

    stage, rows = _raft_placement_capture()
    observed = raft_committed_placements(rows[::-1], stage)
    assert observed.keys() == {"17", "23"}
    assert observed["17"].keys() == {"1", "2", "3", "4"}
    assert observed["17"]["1"] == dict(
        backend="raft",
        generation=0,
        voters=["2", "3", "4"],
        outgoing=["1", "2", "3"],
        membership_index=17,
        applied_index=17,
    )
    assert observed["23"]["1"] == dict(
        backend="raft",
        generation=1,
        voters=["1", "2", "3"],
        outgoing=[],
        membership_index=23,
        applied_index=23,
    )


def test_raft_restart_requires_the_same_ready_and_applied_quorum():
    from recovery.replica_roster import (
        check_placement_sample,
        check_restart_cut,
        voter_set_fingerprint,
    )

    nodes = list("12345")
    stage = dict(
        groups={"17": dict(voters=nodes, quorum=3)},
        placement=dict(backend="raft", generations={"17": dict.fromkeys(nodes, 1)}),
    )

    def sample(*positions):
        return {
            "17": {
                node: dict(
                    group_id=17,
                    local_voter=True,
                    voter_set_known=True,
                    joint_consensus=False,
                    transition_pending=False,
                    voter_count=5,
                    relocation_generation=1,
                    voter_set_fingerprint=list(voter_set_fingerprint([1, 2, 3, 4, 5])),
                    raft_membership_index=10,
                    raft_applied_index=applied,
                )
                for node, applied in zip(nodes, positions, strict=True)
                if applied
            }
        }

    before = check_placement_sample(sample(20, 19, 19, 19, 19), stage)
    during = sample(None, 20, 20, 19, 21)
    ready = {"2", "3", "4"}
    after = check_placement_sample(sample(21, 20, 20, 20, 21), stage)
    # Voters 2, 3 and 5 reached 20 but voter 5 was intermittently offline.
    with pytest.raises(ValueError, match="pre-restart placement cut"):
        check_restart_cut(before, during, after, stage, "1", ready=ready)
    during["17"]["4"]["raft_applied_index"] = 20
    # Voter 5's high-water mark still binds the returning voter.
    late = check_placement_sample(sample(20, 20, 20, 20, 21), stage)
    with pytest.raises(ValueError, match="outage placement cut"):
        check_restart_cut(before, during, late, stage, "1", ready=ready)
    assert check_restart_cut(before, during, after, stage, "1", ready=ready) == {
        "17": 21
    }


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("fault", ["partial_read", "returning", "earlier"])
def test_placement_gate_reconciles_interrupted_rejoin_before_next_stop(backend, fault):
    from unittest.mock import Mock
    from recovery.replica_roster import PLACEMENT_FORMAT, placement_digest

    order = ["1", "2", "3"]
    groups = {"17": dict(voters=order, quorum=2)}
    placement = dict(backend=backend, generations={"17": dict.fromkeys(order, 1)})
    pin = dict(
        order=order,
        groups=groups,
        placement=placement,
        membership_format=PLACEMENT_FORMAT,
        membership_sha256=placement_digest("primary", groups, placement),
        keyrings={node: ["new"] for node in order},
        initial_processes={node: "old-" + node for node in order},
    )
    index = _handoff_key_index(pin)
    processes = {"1": "new-1", "2": "new-2", "3": "old-3"}
    prior = dict(
        cluster="primary",
        voter="2",
        rollout="upgrade",
        cold_reopen=True,
        local_read=fault != "partial_read",
        quorum_healthy=True,
        restart=dict(
            membership_sha256=pin["membership_sha256"],
            ready_before=order,
            ready_during=["1", "3"],
            ready_after=order,
            after_process="new-2",
            processes_after_sha256=digest(processes),
        ),
    )
    # Reconstructing a stop from a freshly ready roster must not move a
    # completed voter's cold-read confirmation onto a different process.
    if fault != "partial_read":
        processes["2" if fault == "returning" else "1"] = "replacement"
    step = rotation_step(
        "primary",
        pin,
        {("primary", node): dict(rollout="upgrade", scope_id=node) for node in order},
        [digest("earlier"), digest(prior)],
        None,
        processes=processes,
        required_keys={("primary", "3"): {"new"}},
        key_index_sha256=digest(index),
    )
    files, observe = Mock(), Mock()
    with pytest.raises(ValueError, match="confirmation|confirmed processes"):
        require_restart_ready(
            step,
            pin,
            cluster="primary",
            voter="3",
            key_index=index,
            observe=observe,
            restart_files=files,
            prior_evidence=prior,
        )
    files.check.assert_not_called()
    observe.assert_not_called()


@pytest.mark.parametrize("lagging", [1, 4])
def test_joint_restart_needs_a_caught_up_quorum_on_each_side(lagging):
    from recovery.replica_roster import raft_restart_placements

    stage, before = _raft_placement_capture()
    before[1]["applied_index"] = 21
    during = [dict(r, applied_index=26) for r in before if r["node_id"] != 2]
    after = [dict(r, applied_index=26) for r in before]
    captures = dict(before=before, during=during, after=after)
    raft_restart_placements(captures, stage, offline=2)
    # One side has two caught-up voters. The other side needs the lagging
    # survivor to have reached the stopped voter's index of 21.
    for row in during:
        if row["group_id"] == 17 and row["node_id"] == lagging:
            row["applied_index"] = 20
    with pytest.raises(ValueError, match="pre-restart placement cut"):
        raft_restart_placements(captures, stage, offline=2)


def test_raft_handoff_preserves_progress_for_unchanged_groups():
    from copy import deepcopy

    from recovery.replica_roster import (
        check_committed_placements,
        raft_committed_placements,
    )

    stage, rows = _raft_placement_capture()
    prior = raft_committed_placements(rows, stage)
    current = deepcopy(prior)
    current["23"]["2"]["applied_index"] += 1
    check_committed_placements(current, stage, prior)
    current["23"]["2"]["applied_index"] = 23
    with pytest.raises(ValueError, match="regressed"):
        check_committed_placements(current, stage, prior)
    for report in current["23"].values():
        report.update(membership_index=25, applied_index=26)
    with pytest.raises(ValueError, match="did not advance"):
        check_committed_placements(current, stage, prior)


@pytest.mark.parametrize(
    "change",
    [
        {"group_id": "17"},
        {"group_id": 18},
        {"node_id": True},
        {"node_id": 5},
        {"membership_index": 16},
        {"membership_index": 0},
        {"applied_index": 16},
        {"applied_index": 17.0},
        {"applied_index": 2**64},
        {"relocation_generation": False},
        {"relocation_generation": 1},
        {"voters": [2, 4, 3]},
        {"voters": [2, 3, 4.0]},
        {"outgoing": [True, 2, 3]},
        {"outgoing": [2, 1, 3]},
        {"outgoing": []},
        {"learner_node_ids": [5]},
    ],
)
def test_raft_placement_rejects_invalid_outgoing_report(change):
    from recovery.replica_roster import raft_committed_placements

    stage, rows = _raft_placement_capture()
    rows[0].update(change)
    with pytest.raises(ValueError):
        raft_committed_placements(rows, stage)


@pytest.mark.parametrize(
    "fault",
    [
        "missing_group",
        "outgoing",
        "incoming",
        "duplicate",
        "backend",
        "generation",
        "quorum",
    ],
)
def test_raft_placement_requires_complete_approved_union(fault):
    from recovery.replica_roster import raft_committed_placements

    stage, rows = _raft_placement_capture()
    if fault == "missing_group":
        del rows[4:]
    elif fault == "outgoing":
        del rows[0]
    elif fault == "incoming":
        del rows[3]
    elif fault == "duplicate":
        rows.append(rows[0])
    elif fault == "backend":
        stage["placement"]["backend"] = "quepaxa"
    elif fault == "generation":
        stage["placement"]["generations"]["17"]["1"] = False
    else:
        stage["groups"]["17"]["outgoing"]["quorum"] = 1
    with pytest.raises(ValueError):
        raft_committed_placements(rows, stage)


@pytest.mark.parametrize("fault", [None, "stage", "reports", "duplicate"])
def test_raft_placement_cli_pins_both_inputs(tmp_path, capsys, fault):
    import hashlib
    import json
    from verify_raft_placement import main

    stage, rows = _raft_placement_capture()
    args = []
    for name, obj in (("stage", stage), ("reports", rows)):
        path = tmp_path / name
        raw = json.dumps(obj).encode()
        if fault == "duplicate" and name == "reports":
            raw = raw.replace(b'"node_id": 1', b'"node_id": 1, "node_id": 1', 1)
        path.write_bytes(raw + (b" " if fault == name else b""))
        args.extend(
            [
                f"--{name}",
                str(path),
                f"--{name}-sha256",
                hashlib.sha256(raw).hexdigest(),
            ]
        )
    if fault:
        with pytest.raises(SystemExit) as error:
            main(args)
        assert error.value.code == 2
        assert not capsys.readouterr().out
    else:
        main(args)
        result = json.loads(capsys.readouterr().out)
        assert result["committed_placements"]["17"]["4"]["generation"] == 9
        with pytest.raises(SystemExit):
            main([*args, "--joint-reports", args[5], "--joint-reports-sha256", args[7]])
        assert not capsys.readouterr().out


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "reversed",
        "reused",
        "lagging",
        "generation",
        "disjoint",
        "dropped",
        "missing",
        "unchanged",
        "two_joint",
        "different_exit",
    ],
)
def test_raft_placement_cli_reconciles_joint_exit_atomically(tmp_path, capsys, fault):
    from copy import deepcopy
    import hashlib
    import json
    from verify_raft_placement import main

    joint, before = _raft_placement_capture()
    stable = deepcopy(joint)
    del stable["groups"]["17"]["outgoing"]
    del stable["placement"]["generations"]["17"]["1"]
    after = deepcopy(before[1:])
    for row in after:
        if row["group_id"] == 17:
            row.update(outgoing=[], membership_index=21, applied_index=22)
    stages = [joint, stable]
    reports = [before, after]
    if fault == "reversed":
        stages.reverse()
        reports.reverse()
    elif fault == "reused":
        before[0]["applied_index"] = 21
    elif fault == "lagging":
        after[0]["applied_index"] = 20
    elif fault == "generation":
        stable["placement"]["generations"]["17"]["2"] = 12
        after[0]["relocation_generation"] = 12
    elif fault == "disjoint":
        del stable["groups"]["23"]
        del stable["placement"]["generations"]["23"]
        del after[3:]
    elif fault == "dropped":
        del after[1]
    elif fault == "missing":
        reports.pop()
    elif fault == "unchanged":
        stages[0] = stable
        reports[0] = after
    elif fault == "two_joint":
        joint["groups"]["23"]["outgoing"] = dict(voters=["1", "2"], quorum=2)
        for row in before[4:]:
            row["outgoing"] = [1, 2]
        for row in after[3:]:
            row.update(membership_index=30, applied_index=30)
    elif fault == "different_exit":
        stable["groups"]["17"]["voters"].reverse()
        for row in after[:3]:
            row["voters"].reverse()
    args = []
    for field, value in (("stage", stages), ("reports", reports)):
        path = tmp_path / field
        raw = json.dumps(value).encode()
        path.write_bytes(raw)
        args.extend(
            [
                f"--{field}",
                str(path),
                f"--{field}-sha256",
                hashlib.sha256(raw).hexdigest(),
            ]
        )
    if fault:
        with pytest.raises(SystemExit) as error:
            main(args)
        assert error.value.code == 2
        assert not capsys.readouterr().out
    else:
        main(args)
        first, second = json.loads(capsys.readouterr().out)
        assert first["committed_placements"]["17"]["1"]["membership_index"] == 17
        assert second["committed_placements"]["17"]["2"]["membership_index"] == 21
        assert "1" not in second["committed_placements"]["17"]

        # An operator restart must preserve the original joint pin even
        # after the stable configuration becomes the only readable view.
        split = args[:4]
        for field, value in (("reports", after), ("joint-reports", before)):
            path = tmp_path / field
            raw = json.dumps(value).encode()
            path.write_bytes(raw)
            split.extend(
                [
                    f"--{field}",
                    str(path),
                    f"--{field}-sha256",
                    hashlib.sha256(raw).hexdigest(),
                ]
            )
        main(split)
        assert json.loads(capsys.readouterr().out) == [first, second]
        for invalid in (split[:-2], split[:-4] + split[-2:], split[:-1] + ["0" * 64]):
            with pytest.raises(SystemExit):
                main(invalid)
            assert not capsys.readouterr().out
        path.write_bytes(raw + b" ")
        with pytest.raises(SystemExit):
            main(split)
        assert not capsys.readouterr().out


@pytest.fixture
def coarse_directory_clock(monkeypatch):
    import stat

    from recovery import generations, restart_files

    original = generations.file_generation

    def same_clock_tick(info):
        pin = original(info)
        # Simulate preallocated directories on a coarse clock. Keep all
        # file pins and directory device and inode checks intact.
        return pin[:2] + (0, 0, 0) if stat.S_ISDIR(info.st_mode) else pin

    monkeypatch.setattr(generations, "file_generation", same_clock_tick)
    monkeypatch.setattr(restart_files, "file_generation", same_clock_tick)


@pytest.mark.usefixtures("coarse_directory_clock")
@pytest.mark.parametrize(
    "origin",
    [
        "node-1/raft-log/state-wal",
        "node-1/wal",
        "table-db",
        "table-db/change_journal",
    ],
)
@pytest.mark.parametrize(
    "appearing",
    [
        "table-directory-key.enrolled",
        "table-db.restore-stage-a-b/directory.key",
        "table-db/change_journal.restore-stage-1-a/directory.key",
        "table-db/frozen-archive-" + "ab" * 32 + "/directory.key",
        "table-db.frozen-import-" + "cd" * 32 + "/directory.key",
        "table-db.frozen-import-"
        + "cd" * 32
        + ".generation-images/"
        + "ef" * 32
        + "/directory.key",
    ],
)
def test_restart_observes_new_peer_table_generations(tmp_path, origin, appearing):
    from recovery.generations import current_generations

    group = tmp_path / "disk/group-17"
    key = group / origin / "directory.key"
    key.parent.mkdir(parents=True)
    key.write_bytes(b"approved key")
    sha = hashlib.sha256(key.read_bytes()).hexdigest()
    item = dict(
        ref="peer",
        format="directory_key",
        owner="peer",
        path=str(key.relative_to(tmp_path)),
        sha256=sha,
    )
    inventory = tmp_path / "scope.json"
    inventory.write_text(json.dumps(dict(version=1, copies=[item])))
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    files = RestartFiles(tmp_path, [scope])
    index = {
        "successor": [
            dict(
                cluster="primary",
                voter="1",
                scope_id="local",
                ref="peer",
                envelope_sha256=sha,
            )
        ]
    }
    table = group / "table-db"
    indexes = table / "indexes/text/wal"
    indexes.mkdir(parents=True)
    (group / "table-db.antfly-generation.lock").touch()
    (group / "table-db.antfly-generation-prepare.lock").touch()
    cleanup = group / "table-db.antfly-generation-cleanup-v1"
    cleanup.mkdir()
    prior = files.check("primary", ["1"], index)
    intent = cleanup / "pending.json"
    intent.touch()
    assert not current_generations(prior)
    with pytest.raises(ValueError, match="unresolved restart table generation control"):
        files.check("primary", ["1"], index)
    intent.unlink()
    observed = files.check("primary", ["1"], index)
    (indexes / "new.log").write_bytes(b"ordinary segment")
    if origin.endswith("change_journal"):
        key.with_name("active.log").write_bytes(b"ordinary journal")
    assert current_generations(observed)
    new = group / appearing
    new.parent.mkdir(parents=True, exist_ok=True)
    new.write_bytes(b"new generation")
    assert not current_generations(observed)
    with pytest.raises(ValueError, match="unlisted restart table"):
        files.check("primary", ["1"], index)


@pytest.mark.usefixtures("coarse_directory_clock")
@pytest.mark.parametrize("suffix", ["state-2-1.snap", "retained/extra.snap"])
def test_restart_rechecks_empty_raft_catalog_snapshot_set(tmp_path, suffix):
    from recovery.generations import current_generations
    from recovery.replica_directories import raft_catalog_stores

    copies = []
    uses = []
    for label, target in raft_catalog_stores(1).items():
        path = tmp_path / target.path / "directory.key"
        path.parent.mkdir(parents=True)
        path.write_bytes(target.owner.encode())
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        copies.append(
            dict(
                ref=label,
                format="directory_key",
                owner=target.owner,
                path=str(path),
                sha256=digest,
            )
        )
        uses.append(
            dict(
                cluster="primary",
                voter="1",
                scope_id="local",
                ref=label,
                envelope_sha256=digest,
            )
        )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    files = RestartFiles(tmp_path, [scope])
    index = {"current": uses}
    prior = files.check("primary", ["1"], index)
    extra = tmp_path / raft_catalog_stores(1)["wal"].path
    extra = extra.parents[1] / "snapshots" / suffix
    extra.parent.mkdir(parents=True)
    assert not current_generations(prior)
    empty = files.check("primary", ["1"], index)
    assert current_generations(empty)
    extra.write_bytes(b"unlisted")
    assert not current_generations(empty)
    with pytest.raises(ValueError, match="unlisted Raft restart snapshot"):
        files.check("primary", ["1"], index)


@pytest.mark.parametrize(
    "field,value",
    [
        ("metadata_group_id", 1),
        ("metadata_incarnation", "12" * 16),
        ("metadata_raft_local_node_id", 3),
        ("metadata_raft_term", 8),
        ("metadata_raft_leader_id", 3),
        ("metadata_raft_role", "candidate"),
        ("metadata_raft_joint_consensus", True),
        ("metadata_raft_voter_count", 4),
        ("metadata_raft_voter_set_fingerprint", "fe" * 32),
        ("metadata_raft_local_voter", False),
        ("metadata_raft_learner_count", 1),
        ("metadata_raft_applied_index", 49),
        ("metadata_raft_applied_index", 55),
        ("metadata_raft_applied_index", True),
        ("metadata_raft_commit_index", 49),
    ],
)
def test_raft_catalog_rotation_requires_all_voters_applied(field, value):
    from recovery.replica_roster import raft_catalog_caught_up

    voters, incarnation, statuses = catalog_sample()
    assert raft_catalog_caught_up(statuses, voters, incarnation, 50)
    assert not raft_catalog_caught_up(statuses[:-1], voters, incarnation, 50)
    assert not raft_catalog_caught_up(statuses, voters, incarnation, 51)
    statuses[1][field] = value
    assert not raft_catalog_caught_up(statuses, voters, incarnation, 50)
    del statuses[1][field]
    assert not raft_catalog_caught_up(statuses, voters, incarnation, 50)


def catalog_sample():
    voters = [1, 2, 3]
    incarnation = "ab" * 16
    statuses = [
        dict(
            metadata_group_id=9223372036854775809,
            metadata_incarnation=incarnation,
            metadata_raft_local_node_id=node,
            metadata_raft_term=7,
            metadata_raft_leader_id=1,
            metadata_raft_role="leader" if node == 1 else "follower",
            metadata_raft_local_voter=True,
            metadata_raft_voter_count=3,
            metadata_raft_voter_set_fingerprint="dfdd4aa4929437c8f1374d06653ce611ad794fe76e47ec84be3bd85a0d5a3230",
            metadata_raft_joint_consensus=False,
            metadata_raft_learner_count=0,
            metadata_raft_commit_index=54,
            metadata_raft_applied_index=50,
        )
        for node in voters
    ]
    return voters, incarnation, statuses


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "cut",
        "behind",
        "term",
        "voters",
        "cluster",
        "opaque",
        "zero_incarnation",
        "invalid_generation",
        "cold_reopen",
        "local_read",
        "quorum_healthy",
        "other_voter",
        "other_cluster",
    ],
)
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_catalog_restart_evidence_gates_rolling_progress(fault, backend):
    from recovery.rolling import check_rolling_recovery, timestamp

    nodes, cluster, before = catalog_sample()
    if fault == "zero_incarnation":
        cluster = "0" * 32
    pending = fault in {"zero_incarnation", "invalid_generation"}
    after = deepcopy(before)
    for row in after:
        row["metadata_raft_commit_index"] = 61
        row["metadata_raft_applied_index"] = 60
        row["metadata_raft_term"] = 8
        row["metadata_raft_leader_id"] = 2
        row["metadata_raft_role"] = (
            "leader" if row["metadata_raft_local_node_id"] == 2 else "follower"
        )
    during = deepcopy(after[1:])
    for row in during:
        row["metadata_raft_commit_index"] = 60
    labels = ["1", "2", "3"]
    groups = {"9223372036854775809": dict(voters=labels, quorum=2)}
    pin = dict(
        order=labels,
        membership_format="catalog-groups-v1",
        membership_sha256=digest([cluster, groups]),
        groups=groups,
        initial_processes={v: "old-" + v for v in labels},
        keyrings={v: ["new"] for v in labels},
    )
    planned = {
        (cluster, v): dict(
            cluster=cluster, voter=v, rollout="upgrade", scope_id=v, stores={v: "new"}
        )
        for v in labels
    }
    restart = dict(
        membership_sha256=pin["membership_sha256"],
        ready_before=labels,
        ready_after=labels,
        before_process="old-1",
        after_process="new-1",
        processes_before_sha256=digest(pin["initial_processes"]),
        processes_after_sha256=digest({**pin["initial_processes"], "1": "new-1"}),
        ready_during=["2", "3"],
        started_at="2026-01-01T00:01:00Z",
        available_keys=["new"],
        raft_catalog=dict(before=before, during=during, after=after),
    )
    if backend == "quepaxa":
        del restart["raft_catalog"]
        sample = quepaxa_restart_sample(cluster)
        restart["quepaxa_catalog"] = sample
        if fault == "missing":
            del restart["quepaxa_catalog"]
        elif fault == "cut":
            sample["during"][0]["prefix"] = "ab" * 32
        elif fault == "behind":
            sample["after"][0]["index"] = 59
        elif fault == "term":
            sample["before"][0]["epoch"] = 2
        elif fault == "voters":
            sample["during"][0]["node"] = 1
        elif fault == "cluster":
            sample["before"][2]["incarnation"] = "12" * 16
        elif fault == "opaque":
            del pin["membership_format"]
    elif fault == "missing":
        del restart["raft_catalog"]
    elif fault == "cut":
        during[0]["metadata_raft_applied_index"] = 53
    elif fault == "behind":
        after[0]["metadata_raft_applied_index"] = 59
    elif fault == "term":
        for row in after:
            row["metadata_raft_term"] = 6
    elif fault == "voters":
        after[0]["metadata_raft_local_node_id"] = nodes[1]
    elif fault == "cluster":
        before[2]["metadata_incarnation"] = "12" * 16
    elif fault == "opaque":
        del pin["membership_format"]

    row = dict(
        cluster=cluster,
        voter="1",
        scope_id="1",
        restart=restart,
        recovered_at="2026-01-01T00:02:00Z",
        cold_reopen=True,
        local_read=True,
        quorum_healthy=True,
    )

    def check():
        return check_rolling_recovery(
            {cluster: pin},
            {},
            planned,
            {} if pending else {(cluster, "1"): row},
            {v: ({}, dict(completed_at="2026-01-01T00:00:00Z")) for v in labels},
            ["old"],
            timestamp("2026-01-01T00:03:00Z"),
            key_index={},
            audited_stores={key: row["stores"] for key, row in planned.items()},
            raft_catalogs={cluster: set(labels)} if backend == "raft" else None,
            quepaxa_catalogs={cluster: set(labels)} if backend == "quepaxa" else None,
            catalog_generations={
                cluster: "not-enrolled" if fault == "invalid_generation" else ""
            },
            progress=True,
        )

    if fault in (
        "cold_reopen",
        "local_read",
        "quorum_healthy",
        "other_voter",
        "other_cluster",
    ):
        # An interrupted rejoin can already have all catalog observations.
        # None of them supplies confirmation that this voter read locally.
        field = fault.removeprefix("other_")
        previous = row.pop(field)
        with pytest.raises(ValueError, match="confirmation"):
            check()
        for value in (False, 1, "other"):
            row[field] = value
            with pytest.raises(ValueError, match="confirmation"):
                check()
        row[field] = previous
        assert check()["steps"][cluster]["voter"] == "2"
    elif fault == "invalid_generation" and backend == "raft":
        assert check()["steps"][cluster]["voter"] == "1"
    elif fault:
        with pytest.raises(ValueError, match="catalog|missing restart evidence"):
            check()
    else:
        assert check()["steps"][cluster]["voter"] == "2"


@pytest.mark.parametrize(
    "field",
    ["metadata_raft_term", "metadata_raft_applied_index", "metadata_raft_commit_index"],
)
def test_catalog_restart_rejects_regression_between_receipts(field):
    from recovery.rolling import require_raft_catalog_restart

    nodes, cluster, before = catalog_sample()
    previous = deepcopy(before)
    for row in previous:
        row[field] += 1
    after = deepcopy(before)
    for row in after:
        row["metadata_raft_applied_index"] = 54
    with pytest.raises(ValueError, match="before restart"):
        require_raft_catalog_restart(
            {"before": before, "during": after[:2], "after": after},
            cluster,
            nodes,
            3,
            50,
            previous,
        )


def quepaxa_restart_sample(cluster):
    def rows(voters, index):
        return [
            dict(
                version=1,
                group=9223372036854775809,
                node=n,
                members=[1, 2, 3],
                epoch=1,
                incarnation=cluster,
                generation="",
                index=index,
                prefix=f"{index:064x}",
            )
            for n in voters
        ]

    return dict(
        before=rows([1, 2, 3], 54), during=rows([2, 3], 60), after=rows([1, 2, 3], 60)
    )


@pytest.mark.parametrize(
    "fault",
    [
        "old",
        "generation",
        "reordered",
        "duplicate",
        "missing",
        "changed_prefix",
        "wrong_group",
        "extra",
        "unknown_member",
        "wrong_voter",
        "history",
        "zero",
        "boolean",
        "truncated",
    ],
)
def test_quepaxa_rotation_binds_every_sample_to_quorum_and_generation(fault):
    from recovery.rolling import require_quepaxa_catalog_restart

    incarnation = "01" * 16
    sample = quepaxa_restart_sample(incarnation)
    previous = (53, "cd" * 32)
    generation = ""
    if fault == "old":
        previous = (55, "cd" * 32)
    elif fault == "history":
        previous = (54, "cd" * 32)
    elif fault == "generation":
        generation = "ee" * 16
    elif fault == "reordered":
        sample["after"].reverse()
    elif fault == "duplicate":
        sample["during"][1] = sample["during"][0]
    elif fault == "missing":
        sample["during"].pop()
    elif fault == "extra":
        sample["during"].append(sample["after"][0])
    elif fault == "changed_prefix":
        for row in sample["after"]:
            row["prefix"] = "de" * 32
    elif fault == "wrong_group":
        sample["after"][0]["group"] = 2
    elif fault == "unknown_member":
        sample["before"][1]["members"] = [1, 2, 4]
    elif fault == "wrong_voter":
        sample["after"][2]["node"] = 2
    elif fault == "zero":
        sample["during"][0]["prefix"] = "00" * 32
    elif fault == "boolean":
        sample["after"][0]["members"][0] = True
    elif fault == "truncated":
        sample["during"][0]["prefix"] = "de" * 31
    with pytest.raises(ValueError, match="QuePaxa"):
        require_quepaxa_catalog_restart(
            sample, incarnation, generation, [1, 2, 3], 1, previous
        )


@pytest.mark.parametrize(
    "fault", [None, "identity", "prefix", "index", "order", "offline", "invalid_index"]
)
def test_catalog_collection_pins_first_valid_response(fault):
    from recovery.replica_roster import collect_quepaxa_catalog_cut

    cluster = "a" * 32
    rows = quepaxa_restart_sample(cluster)["during"]
    requests = []

    def fetch(node, body):
        requests.append(body)
        return rows[node - 2]

    kwargs = dict(offline=1)
    nodes = [1, 2, 3]
    if fault == "identity":
        rows[0]["node"] = 1
    elif fault == "prefix":
        rows[1]["prefix"] = "a" * 64
    elif fault == "index":
        kwargs["index"] = 59
    elif fault == "order":
        nodes.reverse()
    elif fault == "offline":
        kwargs["offline"] = True
    elif fault == "invalid_index":
        kwargs["index"] = False
    if fault:
        with pytest.raises(ValueError):
            collect_quepaxa_catalog_cut(fetch, nodes, cluster, "", **kwargs)
        assert len(requests) == {"identity": 1, "index": 1, "prefix": 2}.get(fault, 0)
    else:
        assert collect_quepaxa_catalog_cut(fetch, nodes, cluster, "", **kwargs) == rows
        assert requests == [
            dict(node=2, incarnation=cluster, generation=""),
            dict(node=3, incarnation=cluster, generation="", index=60),
        ]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "scalar",
        "absent",
        "duplicate",
        "wrong_voter",
        "wrong_leader",
        "joint",
        "shrunk",
        "term",
        "rollback",
        "wrong_order",
        "mixed_term",
        "behind",
        "regressed_commit",
        "later_follower",
        "bool",
    ],
)
def test_raft_restart_replays_surviving_quorum(fault):
    from recovery.rolling import require_raft_catalog_restart

    nodes, cluster, before = catalog_sample()
    during = deepcopy(before[:2])
    after = deepcopy(before)
    for row in during + after:
        row.update(metadata_raft_commit_index=65, metadata_raft_applied_index=64)
    for row in after:
        row.update(metadata_raft_commit_index=66, metadata_raft_applied_index=65)
    evidence = dict(before=before, during=during, after=after)
    if fault == "scalar":
        del evidence["during"]
        evidence["cut"] = 65
    elif fault == "absent":
        during.pop()
    elif fault == "duplicate":
        during[1] = during[0]
    elif fault == "wrong_voter":
        during[1]["metadata_raft_local_node_id"] = 3
    elif fault == "wrong_leader":
        for row in during:
            row.update(metadata_raft_leader_id=3, metadata_raft_role="follower")
    elif fault == "joint":
        during[1]["metadata_raft_joint_consensus"] = True
    elif fault == "shrunk":
        for row in during:
            row["metadata_raft_voter_count"] = 2
    elif fault == "term":
        for row in during:
            row["metadata_raft_term"] = 6
    elif fault == "rollback":
        for row in during:
            row["metadata_raft_term"] = 8
    elif fault == "wrong_order":
        during.reverse()
    elif fault == "mixed_term":
        during[1]["metadata_raft_term"] = 8
    elif fault == "behind":
        after[2]["metadata_raft_applied_index"] = 64
    elif fault == "later_follower":
        during[1]["metadata_raft_commit_index"] = 66
    elif fault == "regressed_commit":
        during[1]["metadata_raft_commit_index"] = 67
    elif fault == "bool":
        during[1]["metadata_raft_applied_index"] = True
    if fault:
        with pytest.raises(ValueError, match="Raft catalog"):
            require_raft_catalog_restart(evidence, cluster, nodes, 3, 50)
    else:
        assert require_raft_catalog_restart(evidence, cluster, nodes, 3, 50) == 65


@pytest.mark.parametrize(
    "fault",
    [
        "wal",
        "snapshot",
        "symlink",
        "missing",
        "changed",
        "unlisted",
        "other_disk",
        "key",
        "lock",
        "package",
        "package_added",
        "partial",
        "pending_previous",
        "pending_live",
        "sealed_live",
        "sealed_unlisted",
        "older_key",
        "older_partial",
        "older_unlisted",
        "reclaimed_previous",
        "archive_root_alias",
        "archive_catalog_alias",
        "archive_alias",
        "archive_wal_alias",
        "report_changed",
        "wrong_manifest",
        "missing_receipt",
        "duplicate_receipt",
        "wrong_envelope",
        "wrong_report",
    ],
)
def test_reclaimed_epoch_requires_sealed_local_history(tmp_path, fault):
    from recovery.generations import current_generations
    from recovery.quepaxa import Shard

    catalog = "ce" * 32
    shard = Shard(42, 2, 3 if fault.startswith("older_") else 2)
    prior = Shard(42, 2, shard.epoch - 1)
    live = tmp_path / shard.wal_path(42, 1, shard.epoch) / "directory.key"
    retired = (tmp_path / prior.wal_path(42, 1, prior.epoch)).parent
    disk = tmp_path / "other" if fault == "other_disk" else tmp_path
    archive = disk / "quepaxa-history-archives" / catalog / f"42-{prior.epoch}"
    manifest = archive / "archive.v1.json"
    sealed = archive / "wal/directory.key"
    retired.mkdir(parents=True)
    (retired / ("quepaxa-genesis-v1-" + "f" * 64)).touch()
    (retired / "quepaxa-serving.v1").touch()

    def write(path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    active = dict(
        ref="active",
        format="directory_key",
        path=str(live),
        owner=shard.wal_owner(1, catalog),
        sha256=write(live, b"active"),
    )
    history = dict(
        ref="history",
        format="directory_key",
        path=str(sealed),
        owner=prior.history_owner(1, catalog),
        sha256=write(sealed, b"history"),
        quepaxa_history=dict(
            manifest_sha256=write(manifest, b"manifest"),
            node=1,
            voters=3,
            compacted=False,
            ready=dict(
                group=42,
                predecessor_epoch=prior.epoch,
                plan_digest=[17] * 32,
                cut=dict(index=33, hash=[37] * 32),
            ),
        ),
    )
    package = archive / "quepaxa-handoff-archive.v1"
    report = tmp_path / "audit.json"
    invalid = {
        "wrong_manifest",
        "missing_receipt",
        "duplicate_receipt",
        "wrong_envelope",
        "wrong_report",
    }
    siblings = {
        "pending_previous": ".pending-42-1",
        "pending_live": ".pending-42-2",
        "sealed_live": "42-2",
        "sealed_unlisted": "42-3",
        "reclaimed_previous": ".reclaimed-42-1",
    }
    pins = {}
    if fault in invalid | {"package", "report_changed"} or fault in siblings:
        history["quepaxa_history"].update(snapshot_index=32, transfer_scope="ab" * 16)
        receipt = dict(
            ref="history",
            expected_sha256=history["sha256"],
            quepaxa_history=history["quepaxa_history"].copy(),
            quepaxa_package_sha256=write(package, b"snapshot"),
        )
        if fault == "wrong_manifest":
            receipt["quepaxa_history"]["manifest_sha256"] = "ef" * 32
        elif fault == "wrong_envelope":
            receipt["expected_sha256"] = "ef" * 32
        count = {"missing_receipt": 0, "duplicate_receipt": 2}.get(fault, 1)
        digest = write(report, json.dumps(dict(copies=[receipt] * count)).encode())
        pins = dict(
            report=report.name,
            report_sha256="ef" * 32 if fault == "wrong_report" else digest,
        )
    rows = [active] if fault == "missing" else [active, history]
    earlier = archive.with_name("42-1")
    if fault in ("older_key", "older_partial"):
        old_key = earlier / "wal/directory.key"
        old_pin = history["quepaxa_history"]
        rows.append(
            dict(
                history,
                ref="older",
                path=str(old_key),
                sha256=write(old_key, b"older"),
                owner=Shard(42, 2, 1).history_owner(1, catalog),
                quepaxa_history=dict(
                    old_pin,
                    ready=dict(old_pin["ready"], predecessor_epoch=1),
                    manifest_sha256=write(earlier / "archive.v1.json", b"older cut"),
                ),
            )
        )
    scope = dict(
        **pins,
        id="local",
        audit="retained-backup-keys",
        inventory="inventory.json",
        inventory_sha256=write(
            tmp_path / "inventory.json",
            json.dumps(dict(version=1, copies=rows)).encode(),
        ),
    )
    files = RestartFiles(tmp_path, [scope])
    index = {
        "key": [
            dict(
                cluster="primary",
                voter="1",
                scope_id="local",
                ref="active",
                envelope_sha256=active["sha256"],
            )
        ]
    }

    def check():
        return files.check("primary", ["1"], index)

    if fault not in invalid | {"missing", "other_disk"}:
        observed = check()
        if fault == "wal":
            (retired / "wal").mkdir()
        elif fault == "snapshot":
            (retired / "quepaxa-handoff-archive.v1").touch()
        elif fault == "symlink":
            (retired / "quepaxa-applied.v1").symlink_to(manifest)
        elif fault == "lock":
            (retired / "quepaxa-applied.lock").write_bytes(b"unexpected")
        elif fault in ("package", "package_added"):
            package.write_bytes(b"changed")
        elif fault == "partial":
            package.with_name(package.name + ".partial").touch()
        elif fault == "older_key":
            write(earlier / "wal/directory.key", b"changed older envelope")
        elif fault in ("older_unlisted", "older_partial"):
            write(earlier / (package.name + ".partial"), b"independent transfer")
        elif fault in siblings:
            # The completed predecessor's envelope and transfer stay intact.
            write(archive.with_name("43-1") / package.name, b"other group")
            assert current_generations(observed)
            check()
            extra = archive.with_name(siblings[fault]) / package.name
            if fault == "pending_live":
                extra = extra.with_name(extra.name + ".partial")
            write(extra, b"independent transfer")
        elif fault.endswith("_alias"):
            # A symlink to the moved directory preserves the leaf inode,
            # envelope and manifest but changes the physical inventory.
            original = {
                "archive_root_alias": archive.parent.parent,
                "archive_catalog_alias": archive.parent,
                "archive_alias": archive,
                "archive_wal_alias": sealed.parent,
            }[fault]
            moved = tmp_path / "moved-history"
            original.rename(moved)
            original.symlink_to(moved, target_is_directory=True)
        elif fault == "report_changed":
            report.write_bytes(b"changed")
        elif fault == "key":
            sealed.write_bytes(b"changed")
        elif fault == "changed":
            manifest.write_bytes(b"changed")
        else:
            (retired.parent / "node-1-quepaxa-epoch-3").mkdir()
        assert not current_generations(observed)
    with pytest.raises(
        ValueError, match="QuePaxa|restart file|restart inputs|restart selector"
    ):
        check()


def test_mounted_quepaxa_history_keeps_only_reachable_prefixes():
    import struct
    from blake3 import blake3
    from recovery.quepaxa import DataProgress, Shard

    def sample(*positions):
        rows = {}
        for node, index in enumerate(positions):
            raw = b"QPC4" + struct.pack("<QQQ", 17, 10, index) + bytes([index]) * 32
            rows[str(node)] = {"17": (raw + blake3(raw).digest()).hex()}
        return rows

    shards = {"17": Shard(17, 10)}
    members = {"17": ["0", "1", "2"]}
    progress = DataProgress(shards)
    progress.sample(sample(5, 6, 7), members)
    mounted = sample(5, 8, 9)
    positions = progress.sample(mounted, members)
    pending = progress.prefixes.between(shards, positions)
    assert pending == {"17": [[6, "06" * 32], [7, "07" * 32]]}
    resumed = DataProgress(shards)
    resumed.resume_mounted(mounted, members, pending)
    positions = resumed.sample(sample(6, 8, 10), members)
    assert resumed.prefixes.between(shards, positions) == {
        "17": [[7, "07" * 32], [9, "09" * 32]]
    }
    positions = resumed.sample(sample(10, 10, 10), members)
    assert resumed.prefixes.between(shards, positions) == {}

    for invalid in (
        None,
        {"99": []},
        {"17": {}},
        {"17": []},
        {"17": pending["17"][::-1]},
        {"17": pending["17"] * 2},
        {"17": [[True, "01" * 32]]},
        {"17": [[6, "ff"]]},
        {"17": [[4, "04" * 32]]},
        {"17": [[8, "08" * 32]]},
        {"17": [[10, "0a" * 32]]},
    ):
        with pytest.raises(ValueError, match="prefix"):
            DataProgress(shards).resume_mounted(mounted, members, invalid)
    # Replaying receipts already supplies these prefixes independently.
    with pytest.raises(ValueError, match="prefix"):
        progress.resume_mounted(mounted, members, {})


def test_restart_capture_waits_for_fixed_outage_cut_without_accepting_bad_evidence():
    import struct
    from blake3 import blake3
    from recovery.quepaxa import DataProgress, RestartCheckpointCapture, Shard

    def sample(**positions):
        rows = {}
        for node, index in positions.items():
            raw = b"QPC2" + struct.pack("<QQQ", 17, 10, index) + bytes([index]) * 32
            rows[node] = {"17": (raw + blake3(raw).digest()).hex()}
        return rows

    members = {"17": {"1": 1, "2": 1, "3": 1}}
    before = sample(**{"1": 8, "2": 8, "3": 6})
    progress = DataProgress({"17": Shard(17, 10)})
    # A pre-stop observation that has since advanced still binds the prefix
    # when a slower survivor passes through the same position during outage.
    progress.sample(sample(**{"1": 7, "2": 6, "3": 5}), members)
    progress.sample(before, members)
    with pytest.raises(ValueError, match="restart voter"):
        RestartCheckpointCapture(progress, "4")
    capture = RestartCheckpointCapture(progress, "1")
    with pytest.raises(ValueError, match="missing outage"):
        capture.after(before)
    conflicting = sample(**{"2": 8, "3": 7})
    raw = bytes.fromhex(conflicting["3"]["17"])[:28] + bytes([99]) * 32
    conflicting["3"]["17"] = (raw + blake3(raw).digest()).hex()
    with pytest.raises(ValueError, match="conflicting QuePaxa log prefix"):
        capture.during(conflicting)
    assert capture.during(sample(**{"2": 8, "3": 7})) is None
    during = sample(**{"2": 9, "3": 10})
    assert capture.during(during) == during
    with pytest.raises(ValueError, match="already captured"):
        capture.during(during)
    pending = sample(**{"1": 9, "2": 11, "3": 12})
    assert capture.after(pending) is None
    with pytest.raises(ValueError, match="missed the outage cut"):
        DataProgress({"17": Shard(17, 10)}).restart(
            dict(before=before, during=during, after=pending), "1", members
        )
    with pytest.raises(ValueError, match="progress"):
        capture.after(sample(**{"1": 8, "2": 11, "3": 12}))
    invalid = deepcopy(pending)
    invalid["1"]["17"] = "00" * 92
    with pytest.raises(ValueError, match="settled"):
        capture.after(invalid)
    ready = sample(**{"1": 10, "2": 14, "3": 15})
    assert capture.after(ready) == ready
    DataProgress({"17": Shard(17, 10)}).restart(
        dict(before=before, during=during, after=ready), "1", members
    )
