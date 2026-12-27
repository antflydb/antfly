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

"""Direct Raft placement reads must be complete, timely and independently bound."""

import json
from unittest.mock import Mock

import pytest

from recovery import raft_placement
from recovery.replica_roster import raft_committed_placements


@pytest.fixture
def stage():
    old = dict(voters=["1", "2", "3"], quorum=2)
    return dict(
        groups={"17": dict(voters=["2", "3", "4"], quorum=2, outgoing=old), "9": old},
        placement=dict(
            backend="raft",
            generations={
                "17": {"1": 0, "2": 0, "3": 2, "4": 9},
                "9": {"1": 1, "2": 1, "3": 0},
            },
        ),
    )


def reply(group, node):
    return dict(
        group_id=group,
        node_id=node,
        relocation_generation={17: [0, 0, 2, 9], 9: [1, 1, 0]}[group][node - 1],
        membership_index=group,
        applied_index=group + node,
        voters=[2, 3, 4] if group == 17 else [1, 2, 3],
        outgoing=[1, 2, 3] if group == 17 else [],
    )


def test_collect_direct_union_once_per_group(stage):
    targets = [(9, 1), (9, 2), (9, 3), (17, 1), (17, 2), (17, 3), (17, 4)]
    calls = []

    def request(node, method, path, body, *, timeout, max_bytes):
        group, expected_node = targets[len(calls)]
        assert method == "POST"
        assert path == "/internal/v1/raft/committed-placement-v1"
        assert isinstance(body, bytes)
        assert type(node) is int and node == expected_node
        assert json.loads(body) == dict(group_id=group, node_id=node)
        assert timeout == 10 - len(calls)
        assert 0 < max_bytes <= 65536
        calls.append((group, node))
        return json.dumps(reply(group, node)).encode()

    rows = raft_placement.collect(stage, request, timeout=10, clock=lambda: len(calls))
    assert calls == targets
    assert rows == [reply(*pair) for pair in targets]
    assert raft_committed_placements(rows, stage)["17"]["1"]["outgoing"] == [
        "1",
        "2",
        "3",
    ]


@pytest.mark.parametrize(
    "fault",
    [
        "backend",
        "missing",
        "extra",
        "quorum",
        "duplicate",
        "invalid_generation",
        "unknown",
    ],
)
def test_invalid_approval_precedes_any_read(stage, fault):
    if fault == "backend":
        stage["placement"]["backend"] = "quepaxa"
    elif fault == "missing":
        del stage["placement"]["generations"]["17"]["1"]
    elif fault == "extra":
        stage["placement"]["generations"]["17"]["5"] = 0
    elif fault == "quorum":
        stage["groups"]["17"]["outgoing"]["quorum"] = 1
    elif fault == "duplicate":
        stage["groups"]["17"]["voters"] = ["2", "2", "4"]
    elif fault == "invalid_generation":
        stage["placement"]["generations"]["17"]["2"] = False
    else:
        stage["other"] = {}
    request = Mock()
    with pytest.raises(ValueError):
        raft_placement.collect(stage, request)
    request.assert_not_called()


@pytest.mark.parametrize(
    "fault",
    [
        "swap_voter",
        "swap_group",
        "boolean",
        "missing",
        "duplicate",
        "empty",
        "nonbytes",
        "oversized",
        "extra",
        "stale",
        "unapplied",
        "generation",
        "order",
    ],
)
def test_direct_read_rejects_unusable_evidence(stage, fault):
    def request(node, method, path, body, *, timeout, max_bytes):
        group = json.loads(body)["group_id"]
        if fault == "swap_voter" and group == 9 and node in (1, 2):
            node = 3 - node
        if fault == "swap_group" and node == 1:
            group = 26 - group
        row = reply(group, node)
        if (group, node) == (9, 1):
            if fault == "boolean":
                row["node_id"] = True
            elif fault == "missing":
                del row["applied_index"]
            elif fault == "duplicate":
                return b'{"applied_index":10,' + json.dumps(row).encode()[1:]
            elif fault == "empty":
                return b""
            elif fault == "nonbytes":
                return row
            elif fault == "oversized":
                return json.dumps(row).encode().ljust(max_bytes + 1)
            elif fault == "extra":
                row["unknown"] = 1
            elif fault == "stale":
                row["membership_index"] -= 1
            elif fault == "unapplied":
                row["applied_index"] = 8
            elif fault == "generation":
                row["relocation_generation"] += 1
            elif fault == "order":
                row["voters"].reverse()
        return json.dumps(row).encode()

    with pytest.raises(ValueError):
        raft_placement.collect(stage, request)


@pytest.mark.parametrize("timeout", [True, 0, -1, float("nan"), float("inf")])
def test_invalid_timeout_does_not_contact_voter(stage, timeout):
    request = Mock()
    with pytest.raises(ValueError):
        raft_placement.collect(stage, request, timeout=timeout)
    request.assert_not_called()


def test_expired_final_read_rejects_whole_capture(stage):
    calls = []

    def request(node, method, path, body, *, timeout, max_bytes):
        calls.append(node)
        return json.dumps(reply(json.loads(body)["group_id"], node)).encode()

    with pytest.raises(TimeoutError):
        raft_placement.collect(stage, request, timeout=7, clock=lambda: len(calls))
    assert len(calls) == 7


def test_total_capture_bound_includes_separators(stage, monkeypatch):
    first = json.dumps(reply(9, 1)).encode()
    monkeypatch.setattr(raft_placement, "MAX_CAPTURE_BYTES", len(first) + 4)
    request = Mock(return_value=first)
    with pytest.raises(ValueError, match="oversized"):
        raft_placement.collect(stage, request)
    request.assert_called_once()


def test_callback_cannot_rebase_approved_generation(stage):
    def request(node, method, path, body, *, timeout, max_bytes):
        stage["placement"]["generations"]["17"]["4"] = 99
        group = json.loads(body)["group_id"]
        row = reply(group, node)
        if node == 4:
            row["relocation_generation"] = 99
        return json.dumps(row).encode()

    with pytest.raises(ValueError, match="placement differs"):
        raft_placement.collect(stage, request)


@pytest.mark.parametrize("offline", [None, 2])
def test_busy_discards_every_earlier_group_and_keeps_approved_stage(stage, offline):
    calls = []
    waits = []

    def request(node, method, path, body, *, timeout, max_bytes):
        group = json.loads(body)["group_id"]
        calls.append((group, node))
        assert timeout == 5 - sum(waits)
        if not waits and node == 4:
            stage["placement"]["generations"]["17"].pop("1")
            raise raft_placement.PlacementBusy()
        row = reply(group, node)
        if waits:
            row["applied_index"] += 20
        return json.dumps(row).encode()

    options = dict(timeout=5, clock=lambda: sum(waits), sleep=waits.append)
    if offline is None:
        rows = raft_placement.collect(stage, request, **options)
    else:
        rows = raft_placement.collect_during_restart(
            stage, request, offline=offline, **options
        )
    expected = [(9, 1), (9, 2), (9, 3), (17, 1), (17, 2), (17, 3), (17, 4)]
    expected = [pair for pair in expected if pair[1] != offline]
    assert calls == expected * 2
    assert waits == [0.05]
    assert [(r["group_id"], r["node_id"]) for r in rows] == expected
    assert all(r["applied_index"] >= 30 for r in rows)


def test_busy_backoff_caps_and_stops_even_if_clock_stalls(stage):
    waits = []
    request = Mock(side_effect=raft_placement.PlacementBusy)
    with pytest.raises(raft_placement.PlacementBusy):
        raft_placement.collect(stage, request, clock=lambda: 0, sleep=waits.append)
    assert request.call_count == 11
    assert waits == [0.05, 0.1, 0.2, 0.4, 0.8] + [1.0] * 5


@pytest.mark.parametrize("elapsed", [0, 0.96, 1.1])
def test_busy_and_sleep_cannot_extend_deadline(stage, elapsed):
    request = Mock(side_effect=raft_placement.PlacementBusy)
    sleep = Mock()

    def clock():
        return 1.1 if sleep.called else elapsed if request.called else 0

    with pytest.raises(TimeoutError):
        raft_placement.collect(stage, request, timeout=1, clock=clock, sleep=sleep)
    request.assert_called_once()
    assert sleep.call_count == int(elapsed == 0)


@pytest.mark.parametrize(
    "error", [TimeoutError(), PermissionError(), ValueError("busy"), OSError("503")]
)
def test_only_explicit_busy_is_retried(stage, error):
    sleep = Mock()
    request = Mock(side_effect=[raft_placement.PlacementBusy(), error])
    with pytest.raises(type(error)) as exc:
        raft_placement.collect(stage, request, sleep=sleep)
    assert exc.value is error
    assert request.call_count == 2
    sleep.assert_called_once_with(0.05)


@pytest.mark.parametrize(
    "invalid",
    [
        {"membership_index": 8},
        {"outgoing": [3]},
        {"relocation_generation": False},
        {"voters": [True, 2, 3]},
        {"unexpected": 1},
    ],
)
def test_busy_cannot_mask_prior_invalid_report(stage, invalid):
    request = Mock(
        side_effect=[
            json.dumps(reply(9, 1)).encode(),
            json.dumps(dict(reply(9, 2), **invalid)).encode(),
            raft_placement.PlacementBusy(),
        ]
    )
    sleep = Mock()
    with pytest.raises(ValueError, match="placement differs"):
        raft_placement.collect(stage, request, sleep=sleep)
    assert request.call_count == 2
    sleep.assert_not_called()


@pytest.fixture
def stages(stage):
    from copy import deepcopy

    stable = deepcopy(stage)
    del stable["groups"]["17"]["outgoing"]
    del stable["placement"]["generations"]["17"]["1"]
    return [stage, stable]


def exit_reply(target, exit_index=31):
    row = reply(target["group_id"], target["node_id"])
    if row["group_id"] == 17 and "prior_to_exit" not in target:
        row.update(
            outgoing=[], membership_index=exit_index, applied_index=exit_index + 3
        )
    return row


def test_exit_anchors_every_joint_request_to_the_observed_stable_index(stages):
    calls = []

    def request(node, method, path, body, *, timeout, max_bytes):
        assert method == "POST" and path == raft_placement.ENDPOINT
        target = json.loads(body)
        assert node == target["node_id"]
        calls.append(target)
        return json.dumps(exit_reply(target)).encode()

    joint, stable = raft_placement.collect_after_exit(stages, request)
    expected = [
        dict(group_id=g, node_id=n)
        for g, n in [(9, 1), (9, 2), (9, 3), (17, 2), (17, 3), (17, 4)]
    ]
    historical = [dict(group_id=17, node_id=n, prior_to_exit=31) for n in (1, 2, 3, 4)]
    assert calls == expected + historical
    assert stable == [exit_reply(t) for t in expected]
    assert joint == stable[:3] + [exit_reply(t) for t in historical]
    assert joint[0] is not stable[0]


@pytest.mark.parametrize(
    "fault",
    [
        "one",
        "reverse",
        "two_joint",
        "no_joint",
        "outgoing",
        "missing_group",
        "generation",
        "order",
        "backend",
        "missing_voter",
    ],
)
def test_invalid_exit_pair_rejected_before_reading_stable(stages, fault):
    joint, stable = stages
    if fault == "one":
        stages.pop()
    elif fault == "reverse":
        stages.reverse()
    elif fault == "two_joint":
        joint["groups"]["9"]["outgoing"] = dict(voters=["1", "2", "4"], quorum=2)
        joint["placement"]["generations"]["9"]["4"] = 9
    elif fault == "no_joint":
        stages[0] = stable
    elif fault == "outgoing":
        stages[1] = joint
    elif fault == "missing_group":
        del stable["groups"]["9"]
        del stable["placement"]["generations"]["9"]
    elif fault == "generation":
        stable["placement"]["generations"]["17"]["4"] += 1
    elif fault == "order":
        stable["groups"]["17"]["voters"].reverse()
    elif fault == "backend":
        joint["placement"]["backend"] = "quepaxa"
    else:
        del joint["placement"]["generations"]["17"]["1"]
    request = Mock()
    with pytest.raises(ValueError):
        raft_placement.collect_after_exit(stages, request)
    request.assert_not_called()


@pytest.mark.parametrize(
    "fault", ["missing", "swapped", "current", "late", "generation", "index", "order"]
)
def test_invalid_retained_observations_block_exit(stages, fault):
    def request(node, method, path, body, *, timeout, max_bytes):
        target = json.loads(body)
        row = exit_reply(target)
        if "prior_to_exit" in target and node == 3:
            if fault == "missing":
                return b"null"
            if fault == "swapped":
                row["node_id"] = 4
            elif fault == "current":
                row = exit_reply(dict(node_id=3, group_id=17))
            elif fault == "late":
                row["applied_index"] = target["prior_to_exit"]
            elif fault == "generation":
                row["relocation_generation"] += 1
            elif fault == "index":
                row["membership_index"] += 1
            else:
                row["outgoing"].reverse()
        return json.dumps(row).encode()

    with pytest.raises(ValueError):
        raft_placement.collect_after_exit(stages, request)


def test_exit_busy_restarts_stable_and_joint_under_one_deadline(stages):
    calls = []
    waits = []

    def request(node, method, path, body, *, timeout, max_bytes):
        assert timeout == 5 - sum(waits)
        target = json.loads(body)
        calls.append(target)
        if not waits and "prior_to_exit" in target and node == 4:
            stages.clear()
            raise raft_placement.PlacementBusy()
        return json.dumps(exit_reply(target, exit_index=33 if waits else 31)).encode()

    _, stable = raft_placement.collect_after_exit(
        stages, request, timeout=5, clock=lambda: sum(waits), sleep=waits.append
    )
    assert waits == [0.05]
    assert len(calls) == 20
    assert calls[:6] == calls[10:16]
    assert [t["prior_to_exit"] for t in calls if "prior_to_exit" in t] == [31] * 4 + [
        33
    ] * 4
    assert stable[-1]["membership_index"] == 33


def test_exit_reads_share_deadline(stages):
    calls = []

    def request(node, method, path, body, *, timeout, max_bytes):
        assert timeout == 8 - len(calls)
        target = json.loads(body)
        calls.append(target)
        return json.dumps(exit_reply(target)).encode()

    with pytest.raises(TimeoutError):
        raft_placement.collect_after_exit(
            stages, request, timeout=8, clock=lambda: len(calls)
        )
    assert len(calls) == 8


def test_exit_size_bound_includes_both_captures_and_shared_groups(stages, monkeypatch):
    def request(node, method, path, body, *, timeout, max_bytes):
        return json.dumps(exit_reply(json.loads(body))).encode()

    captures = raft_placement.collect_after_exit(stages, request)
    required = len(json.dumps(captures))
    monkeypatch.setattr(raft_placement, "MAX_CAPTURE_BYTES", required)
    assert raft_placement.collect_after_exit(stages, request) == captures
    monkeypatch.setattr(raft_placement, "MAX_CAPTURE_BYTES", required - 1)
    with pytest.raises(ValueError, match="oversized"):
        raft_placement.collect_after_exit(stages, request)


@pytest.mark.parametrize("offline", [1, 2, 4])
def test_collect_outage_preserves_both_sets_and_all_other_groups(stage, offline):
    from recovery.replica_roster import raft_outage_placements

    calls = []

    def request(node, method, path, body, **kwargs):
        assert node != offline
        group = json.loads(body)["group_id"]
        calls.append((group, node))
        return json.dumps(reply(group, node)).encode()

    rows = raft_placement.collect_during_restart(stage, request, offline=offline)
    assert calls == [
        (g, n)
        for g in (9, 17)
        for n in (1, 2, 3, 4)
        if n != offline and (g != 9 or n != 4)
    ]
    sample = raft_outage_placements(rows, stage, offline=offline)
    for row in sample["17"].values():
        assert row["voters"] == ["2", "3", "4"]
        assert row["outgoing"] == ["1", "2", "3"]
    with pytest.raises(ValueError):
        raft_committed_placements(rows, stage)
    for incomplete in (rows[:-1], rows + [reply(17, offline)], rows + rows[:1]):
        with pytest.raises(ValueError):
            raft_outage_placements(incomplete, stage, offline=offline)


@pytest.mark.parametrize("offline", [False, 0, None, "1", 5, 2**64])
def test_invalid_outage_voter_stops_before_collection(stage, offline):
    request = Mock()
    with pytest.raises(ValueError):
        raft_placement.collect_during_restart(stage, request, offline=offline)
    request.assert_not_called()


@pytest.mark.parametrize("side", ["incoming", "outgoing", "other_group"])
def test_outage_requires_every_majority_before_first_request(stage, side):
    if side == "other_group":
        stage["groups"]["9"]["voters"].remove("3")
        del stage["placement"]["generations"]["9"]["3"]
    elif side == "incoming":
        stage["groups"]["17"]["voters"].remove("3")
    else:
        stage["groups"]["17"]["outgoing"] = dict(voters=["1", "2"], quorum=2)
    request = Mock()
    with pytest.raises(ValueError, match="majority"):
        raft_placement.collect_during_restart(stage, request, offline=2)
    request.assert_not_called()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "wrong_node",
        "missed_write",
        "incoming_behind",
        "outgoing_behind",
        "other_entry",
        "commit_regression",
        "invalid_pin",
    ],
)
def test_verify_joint_restart_from_independent_pins(stage, fault, tmp_path, capsys):
    import hashlib
    from verify_raft_placement import main

    def rows(delta, offline=None):
        return [
            dict(reply(group, node), applied_index=group + delta)
            for group, nodes in ((9, [1, 2, 3]), (17, [1, 2, 3, 4]))
            for node in nodes
            if node != offline
        ]

    captures = dict(before=rows(5), during=rows(6, 2), after=rows(7))
    if fault == "missing":
        del captures["during"]
    elif fault == "missed_write":
        captures["after"][1]["applied_index"] = 14
    elif fault in ("incoming_behind", "outgoing_behind"):
        # The fastest surviving voter covers the stopped voter's index.
        # One of the two majorities still needs another local apply.
        lagging = 4 if fault == "incoming_behind" else 1
        for row in captures["before"]:
            if row["group_id"] == 17 and row["node_id"] == 2:
                row["applied_index"] = 23
        for row in captures["during"]:
            if row["group_id"] == 17 and row["node_id"] == lagging:
                row["applied_index"] = 22
    elif fault == "other_entry":
        for row in captures["during"]:
            row["membership_index"] += 1
    elif fault == "commit_regression":
        captures["during"][-1]["applied_index"] = 17
    args = ["--restarting-voter", "1" if fault == "wrong_node" else "2"]
    for name, data in (("stage", stage), ("reports", captures)):
        raw = json.dumps(data).encode()
        path = tmp_path / name
        path.write_bytes(raw)
        args.extend(
            [
                f"--{name}",
                str(path),
                f"--{name}-sha256",
                hashlib.sha256(raw).hexdigest(),
            ]
        )
    if fault == "invalid_pin":
        args[-1] = "ff" * 32
    if fault:
        with pytest.raises(SystemExit) as exc:
            main(args)
        assert exc.value.code == 2 and not capsys.readouterr().out
    else:
        main(args)
        receipt = json.loads(capsys.readouterr().out)
        assert set(receipt) == {
            "placement_before",
            "placement_during",
            "placement_after",
        }
        assert set(receipt["placement_during"]["17"]) == {"1", "3", "4"}
        assert receipt["placement_after"]["9"]["2"]["applied_index"] == 16
