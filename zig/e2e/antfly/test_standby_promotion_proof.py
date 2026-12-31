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

"""Offline promotion proofs with a delayed write racing primary fencing."""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
import test_replication_conformance as replication
import test_standby as ha


def _ack(lsn):
    return {
        "action": "acknowledge",
        "target_lsn": lsn,
        "durability": {
            "status": "satisfied",
            "mode": "remote_apply",
            "target_lsn": lsn,
            "progress_lsn": lsn,
            "satisfied_count": 1,
            "required_count": 1,
        },
    }


def _scenario(monkeypatch, tail=17):
    primary = Mock(
        node_id="primary-a",
        cluster_id=10,
        shard_id=0,
        table_id=0,
        timeline_id=3,
        epoch=8,
    )
    standby = Mock(node_id="standby-a", url="standby")
    cluster = SimpleNamespace(primary=primary, standby=standby)
    monkeypatch.setattr(ha, "_primary_lsn", Mock(side_effect=[16, tail]))
    monkeypatch.setattr(ha, "_wait_for_primary_slot_applied", Mock())
    monkeypatch.setattr(ha, "_wait_for_standby_applied", Mock())
    monkeypatch.setattr(ha, "_wait_for_promoted_primary_missing_lookup", Mock())
    old = ha._identity(cluster)
    new = dict(old, timeline_id=4, epoch=9)
    receipt = {
        "identity": new,
        "old_primary_id": "primary-a",
        "promoted_node_id": "standby-a",
        "parent_timeline_id": 3,
        "parent_epoch": 8,
        "new_timeline_id": 4,
        "new_epoch": 9,
        "required_lsn": tail,
        "observed_lsn": tail,
        "generation": 1,
        "forced": False,
        "token": "frozen-tail",
    }
    assessment = {
        "required_lsn": tail,
        "received_lsn": tail,
        "applied_lsn": tail,
        "fencing_confirmed": True,
        "safe": True,
        "force": False,
        "data_loss_possible": False,
    }
    promotion = {
        "node_id": "standby-a",
        "switch_lsn": tail + 1,
        "old_identity": old,
        "new_identity": new,
        "forced": False,
        "data_loss_possible": False,
    }
    result = {
        "fence_generation": 1,
        "fence_token": "frozen-tail",
        "forced": False,
        "assessment": assessment,
        "promotion": promotion,
    }
    before, after = _ack(16), _ack(tail)
    replica = deepcopy(receipt)
    primary.admin_post.side_effect = [
        {"gate": before},
        {"receipt": receipt},
        {"gate": after},
        {"decision": {"action": "reject_fenced_primary"}},
    ]
    standby.admin_post.side_effect = [{"receipt": replica}, result]
    return cluster, {
        "before": before,
        "receipt": receipt,
        "after": after,
        "durability": after["durability"],
        "replica": replica,
        "result": result,
        "assessment": assessment,
        "promotion": promotion,
    }


@pytest.mark.parametrize("tail", [16, 17])
def test_promotion_rechecks_remote_apply_at_exact_frozen_tail(monkeypatch, tail):
    cluster, _ = _scenario(monkeypatch, tail)
    replication._promote_applied_standby(cluster, "docs", acknowledged_lsn=16)
    cluster.standby.restart.assert_called_once_with()
    assert ha._wait_for_standby_applied.call_args_list == [
        call(cluster, 16),
        call(cluster, 16, require_live_replication=True),
        call(cluster, tail),
    ]
    assert ha._wait_for_primary_slot_applied.call_args_list == [
        call(cluster, "standby-a", 16),
        call(cluster, "standby-a", tail),
    ]
    policy = ha._sync_policy("remote_apply")
    assert cluster.primary.admin_post.call_args_list == [
        call("/commit/check", {"target_lsn": 16, "sync_policy": policy}),
        call("/fence", ha._promotion_fence_request(cluster, 16)),
        call("/commit/check", {"target_lsn": tail, "sync_policy": policy}),
        call(
            "/write/check",
            {"role": "primary", "expected_identity": ha._identity(cluster)},
        ),
    ]
    assert cluster.standby.admin_post.call_args_list == [
        call("/fence", ha._promotion_fence_request(cluster, tail)),
        call("/promotion/current-fence", {}),
    ]


@pytest.mark.parametrize("acknowledged,tail", [(17, 17), (16, 15)])
def test_promotion_rejects_primary_regression(monkeypatch, acknowledged, tail):
    cluster, _ = _scenario(monkeypatch, tail)
    with pytest.raises(AssertionError):
        replication._promote_applied_standby(
            cluster, "docs", acknowledged_lsn=acknowledged
        )
    cluster.standby.admin_post.assert_not_called()


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("before", "action", "wait_for_standby"),
        ("receipt", "required_lsn", 16),
        ("receipt", "observed_lsn", 16),
        ("receipt", "parent_epoch", 7),
        ("after", "action", "reject"),
        ("after", "target_lsn", 16),
        ("durability", "mode", "remote_write"),
        ("durability", "progress_lsn", 16),
    ],
)
def test_missing_frozen_ack_stops_before_standby_fence(
    monkeypatch, section, field, value
):
    cluster, proof = _scenario(monkeypatch)
    proof[section][field] = value
    with pytest.raises(AssertionError):
        replication._promote_applied_standby(cluster, "docs", acknowledged_lsn=16)
    cluster.standby.admin_post.assert_not_called()


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("replica", "token", "other"),
        ("replica", "required_lsn", 16),
        ("result", "fence_generation", 2),
        ("result", "fence_token", "other"),
        ("assessment", "applied_lsn", 16),
        ("assessment", "received_lsn", 18),
        ("assessment", "fencing_confirmed", False),
        ("promotion", "forced", True),
        ("promotion", "new_identity", {}),
        ("promotion", "switch_lsn", 17),
        ("promotion", "switch_lsn", 19),
    ],
)
def test_promotion_rejects_mismatched_proof(monkeypatch, section, field, value):
    cluster, proof = _scenario(monkeypatch)
    proof[section][field] = value
    with pytest.raises(AssertionError):
        replication._promote_applied_standby(cluster, "docs", acknowledged_lsn=16)
    ha._wait_for_promoted_primary_missing_lookup.assert_not_called()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "warm_fence_changed",
        "warm_tail_advanced",
        "cold_fence_lost",
        "cold_token_changed",
        "cold_old_identity",
        "cold_wrong_role",
        "cold_rollback",
        "cold_next_lsn",
    ],
)
def test_authenticated_promotion_recovers_the_exact_frozen_writer(monkeypatch, fault):
    cluster, proof = _scenario(monkeypatch)
    ha._primary_lsn.side_effect = [16, 17, 17]
    writer = Mock(side_effect=["warm", "cold"])
    monkeypatch.setattr(ha, "_authenticated_promoted_writer", writer)
    identity = {"store_id": 1}
    client, receipt = ha._promote_context_standby(cluster, 16, identity)
    assert client == "warm" and receipt == proof["receipt"]
    ha._wait_for_promoted_primary_missing_lookup.assert_not_called()
    # A delayed write advanced the acknowledged prefix from 16 to 17.
    # The promoted writer starts at 18 even after both processes stop.
    held = {"held": True, "receipt": receipt}
    warm = deepcopy(held)
    cold = deepcopy(held)
    if fault == "warm_fence_changed":
        warm["receipt"]["required_lsn"] = 16
    if fault == "cold_fence_lost":
        cold["held"] = False
    if fault == "cold_token_changed":
        cold["receipt"]["token"] = "other"
    cluster.primary.admin_get.return_value = held
    cluster.standby.admin_get.side_effect = [
        warm,
        {"snapshot": {"current_lsn": 19 if fault == "warm_tail_advanced" else 18}},
        cold,
    ]
    decision = {
        "action": "open_promoted_primary",
        "role": "primary" if fault == "cold_wrong_role" else "promoted_standby",
        "identity": ha._identity(cluster)
        if fault == "cold_old_identity"
        else receipt["identity"],
        "durable_lsn": 17 if fault == "cold_rollback" else 18,
        "next_lsn": 20 if fault == "cold_next_lsn" else 19,
    }
    recovered = Mock(return_value={"decision": decision})
    monkeypatch.setattr(ha, "_wait_for_promoted_write_check", recovered)
    cluster.standby.restart.reset_mock()
    order = Mock()
    order.attach_mock(cluster.primary.stop, "stop")
    order.attach_mock(cluster.standby.restart, "restart")
    if fault:
        with pytest.raises(AssertionError):
            ha._restart_promoted_statement_writer(cluster, receipt, identity)
        writer.assert_called_once_with(cluster, identity)
        return
    assert ha._restart_promoted_statement_writer(cluster, receipt, identity) == "cold"
    assert order.mock_calls == [call.stop(), call.restart()]
    recovered.assert_called_once_with(
        cluster, {"role": "standby", "expected_identity": receipt["identity"]}
    )
    assert writer.call_args_list == [call(cluster, identity)] * 2
