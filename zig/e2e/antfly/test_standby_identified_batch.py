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

"""Recover a lost public batch reply after synchronous standby promotion."""

import pytest
import requests
import test_standby as standby_tests
from replication_recovery_workload import withhold_batch_reply

ha_cluster = standby_tests.ha_cluster
pytestmark = pytest.mark.ha_standby


def _increment(amount):
    return {
        "sync_level": "write",
        "transforms": [
            {
                "key": "doc:counter",
                "operations": [{"op": "$inc", "path": "$.counter", "value": amount}],
            }
        ],
    }


def test_standby_promotion_recovers_lost_identified_increment_reply(ha_cluster):
    table = "ha_identified_increment"
    standby_tests._bootstrap_table_standby(ha_cluster, table)
    primary, standby = ha_cluster.primary, ha_cluster.standby
    group = primary.shard_id
    assert group is not None
    headers = {"Idempotency-Key": f"{group}:lost-increment"}
    fresh = {"Idempotency-Key": f"{group}:new-increment"}
    batch = _increment(1)
    expected = {"status": "committed", "inserted": 0, "deleted": 0, "transformed": 1}
    seed_lsn, _ = standby_tests._write_and_wait_for_standby_durability(
        ha_cluster, table, {"doc:counter": {"counter": 0}}
    )

    # The client sees a transport error. Only the test can inspect the first
    # response. Even if its ACK budget expired, never resubmit before failover.
    with requests.Session() as session:
        lost = withhold_batch_reply(
            session,
            primary.url + standby_tests.DB_API_ROOT,
            table,
            batch,
            headers=headers,
        )
    lsn, _ = standby_tests._wait_for_batch_durability(ha_cluster, lost)
    assert lsn > seed_lsn
    if lost.status_code != 503:
        assert lost.status_code == 201, lost.text
        assert lost.json() == expected
    gate = primary.admin_post(
        "/commit/check",
        {"target_lsn": lsn, "sync_policy": standby_tests._sync_policy("remote_apply")},
    )["gate"]
    assert gate["action"] == "acknowledge", gate
    assert gate["durability"]["mode"] == "remote_apply"
    assert gate["durability"]["progress_lsn"] >= lsn
    assert primary.lookup_key(table, "doc:counter") == {"counter": 1}

    # Reopen the applied prefix before promoting. The retry must recover a
    # durable decision even though neither server has answered a retry yet.
    standby.restart()
    standby_tests._wait_for_standby_applied(
        ha_cluster, lsn, require_live_replication=True
    )
    assert standby.lookup_key(table, "doc:counter", consistency="stale") == {
        "counter": 1
    }
    fence = standby_tests._promotion_fence_request(ha_cluster, lsn)
    primary.admin_post("/fence", fence)
    standby.admin_post("/fence", fence)
    promotion = standby.admin_post("/promotion/current-fence", {})["promotion"]
    assert promotion["forced"] is False
    assert promotion["data_loss_possible"] is False
    assert promotion["switch_lsn"] == lsn + 1
    standby_tests._wait_for_promoted_primary_missing_lookup(ha_cluster, table, "absent")

    def submit(node, identity, payload):
        return node._request(
            "POST",
            f"{node.url}{standby_tests.DB_API_ROOT}/tables/{table}/batch",
            headers=identity,
            json=payload,
            timeout=30,
        )

    # A former primary must reject even a matching local receipt.
    for identity in (headers, fresh):
        rejected = submit(primary, identity, batch)
        assert rejected.status_code == 409, rejected.text
        assert rejected.text == "fenced primary rejects writes"
    assert primary.lookup_key(table, "doc:counter", consistency="stale") == {
        "counter": 1
    }
    assert standby_tests._primary_lsn(ha_cluster) == lsn

    before = standby.admin_get("/primary/status")["snapshot"]["current_lsn"]
    assert before == promotion["switch_lsn"]
    replay = submit(standby, headers, batch)
    assert replay.status_code == 201, replay.text
    assert replay.json() == expected
    assert standby.lookup_key(table, "doc:counter") == {"counter": 1}
    collision = submit(standby, headers, _increment(8))
    assert collision.status_code == 409, collision.text
    assert collision.text == "Idempotency-Key was already used for a different batch"

    # The promoted node can recover receipts, but lacks a replacement
    # synchronous standby and cannot append an unseen mutation.
    blocked = submit(standby, fresh, batch)
    assert blocked.status_code == 503, blocked.text
    assert blocked.json()["code"] == "ha_mutation_not_replicated"
    assert blocked.json()["surface"] == "document_batch"
    again = submit(standby, headers, batch)
    assert again.status_code == 201, again.text
    assert again.json() == replay.json()
    assert standby.lookup_key(table, "doc:counter") == {"counter": 1}
    assert standby.admin_get("/primary/status")["snapshot"]["current_lsn"] == before
