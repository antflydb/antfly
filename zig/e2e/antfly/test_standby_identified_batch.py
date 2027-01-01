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

"""Verify identified batch receipts across synchronous standby outages and promotion."""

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


def _submit(node, table, identity, payload):
    return node._request(
        "POST",
        f"{node.url}{standby_tests.DB_API_ROOT}/tables/{table}/batch",
        headers=identity,
        json=payload,
        timeout=30,
    )


def test_standby_identified_receipts_track_independent_acknowledgements(ha_cluster):
    table = "ha_independent_receipts"
    standby_tests._bootstrap_table_standby(ha_cluster, table)
    primary, standby = ha_cluster.primary, ha_cluster.standby
    group = primary.shard_id
    assert group is not None
    first = {"Idempotency-Key": f"{group}:seed"}
    second = {"Idempotency-Key": f"{group}:increment"}
    seed = {"sync_level": "write", "inserts": {"doc:counter": {"counter": 0}}}
    increment = _increment(1)
    seeded = {"status": "committed", "inserted": 1, "deleted": 0, "transformed": 0}
    advanced = {"status": "committed", "inserted": 0, "deleted": 0, "transformed": 1}

    def committed(response, expected):
        assert response.status_code == 201, response.text
        assert response.json() == expected

    def pending(response):
        assert response.status_code == 503, response.text
        assert response.text == (
            "write committed locally; standby durability acknowledgment pending"
        )

    def counter_version():
        path = standby_tests.lookup_key_path(table, "doc:counter")
        response = primary._request(
            "GET",
            f"{primary.url}{standby_tests.DB_API_ROOT}{path}",
            params={"consistency": "read_index"},
            timeout=10,
        )
        assert primary._check(response) == {"counter": 1}
        return response.headers["X-Antfly-Version"]

    def gate(lsn):
        return primary.admin_post(
            "/commit/check",
            {
                "target_lsn": lsn,
                "sync_policy": standby_tests._sync_policy("remote_apply"),
            },
        )["gate"]

    # Establish A's completed receipt even if its first reply missed the
    # synchronous acknowledgement deadline. Do not replay until both sides agree.
    original = _submit(primary, table, first, seed)
    first_lsn, _ = standby_tests._wait_for_batch_durability(ha_cluster, original)
    if original.status_code == 201:
        committed(original, seeded)
    else:
        pending(original)
    assert gate(first_lsn)["action"] == "acknowledge"
    committed(_submit(primary, table, first, seed), seeded)
    assert standby_tests._primary_lsn(ha_cluster) == first_lsn

    # Keep the original primary and its append permission. Only remote
    # application is withheld, so B must commit locally before returning 503.
    standby.stop()
    pending(_submit(primary, table, second, increment))
    second_lsn = standby_tests._primary_lsn(ha_cluster)
    assert second_lsn > first_lsn
    version = counter_version()

    for restart in (False, True):
        if restart:
            primary.restart()
        blocked = gate(second_lsn)
        assert blocked["action"] == "wait_for_standby", blocked
        assert blocked["durability"]["status"] == "would_block", blocked
        # A must remain independently replayable. An accidental re-execution
        # of A would reset B's counter, and a second B would increment it.
        committed(_submit(primary, table, first, seed), seeded)
        assert counter_version() == version
        pending(_submit(primary, table, second, increment))
        assert counter_version() == version
        assert standby_tests._primary_lsn(ha_cluster) == second_lsn

    standby.start()
    standby_tests._wait_for_standby_applied(
        ha_cluster, second_lsn, require_live_replication=True
    )
    standby_tests._wait_for_primary_slot_applied(
        ha_cluster, standby.slot_name, second_lsn
    )
    assert gate(second_lsn)["action"] == "acknowledge"
    assert standby_tests._wait_for_standby_lookup(ha_cluster, table, "doc:counter") == {
        "counter": 1
    }
    committed(_submit(primary, table, second, increment), advanced)
    assert counter_version() == version
    committed(_submit(primary, table, first, seed), seeded)
    assert counter_version() == version
    assert standby_tests._primary_lsn(ha_cluster) == second_lsn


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

    # A former primary must reject even a matching local receipt.
    for identity in (headers, fresh):
        rejected = _submit(primary, table, identity, batch)
        assert rejected.status_code == 409, rejected.text
        assert rejected.text == "fenced primary rejects writes"
    assert primary.lookup_key(table, "doc:counter", consistency="stale") == {
        "counter": 1
    }
    assert standby_tests._primary_lsn(ha_cluster) == lsn

    before = standby.admin_get("/primary/status")["snapshot"]["current_lsn"]
    assert before == promotion["switch_lsn"]
    replay = _submit(standby, table, headers, batch)
    assert replay.status_code == 201, replay.text
    assert replay.json() == expected
    assert standby.lookup_key(table, "doc:counter") == {"counter": 1}
    collision = _submit(standby, table, headers, _increment(8))
    assert collision.status_code == 409, collision.text
    assert collision.text == "Idempotency-Key was already used for a different batch"

    # The promoted node can recover receipts, but lacks a replacement
    # synchronous standby and cannot append an unseen mutation.
    blocked = _submit(standby, table, fresh, batch)
    assert blocked.status_code == 503, blocked.text
    assert blocked.json()["code"] == "ha_mutation_not_replicated"
    assert blocked.json()["surface"] == "document_batch"
    again = _submit(standby, table, headers, batch)
    assert again.status_code == 201, again.text
    assert again.json() == replay.json()
    assert standby.lookup_key(table, "doc:counter") == {"counter": 1}
    assert standby.admin_get("/primary/status")["snapshot"]["current_lsn"] == before
