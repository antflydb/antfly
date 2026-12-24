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


def test_busy_discards_every_earlier_group_and_keeps_approved_stage(stage):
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

    rows = raft_placement.collect(
        stage, request, timeout=5, clock=lambda: sum(waits), sleep=waits.append
    )
    expected = [(9, 1), (9, 2), (9, 3), (17, 1), (17, 2), (17, 3), (17, 4)]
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
