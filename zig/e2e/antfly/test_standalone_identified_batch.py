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

"""Public shard-scoped batch decisions on a Raft-free standalone server."""

import os

import pytest
from conftest import ready_index_status
from helpers import wait_until
from replication_recovery_workload import withhold_batch_reply


def _increment(amount):
    return {
        "sync_level": "write",
        "transforms": [
            {
                "key": "source",
                "operations": [{"op": "$inc", "path": "$.counter", "value": amount}],
            }
        ],
    }


@pytest.mark.fresh_antfly_process
@pytest.mark.e2e_resource("antfly_process")
def test_standalone_identified_increment_recovers_after_restart(monkeypatch, request):
    if os.environ.get("ANTFLY_STATEFUL_URL"):
        pytest.skip("requires a test-owned standalone process")
    monkeypatch.delenv("ANTFLY_E2E_STATEFUL_RAFT", raising=False)
    api = request.getfixturevalue("stateful_api")
    table = "standalone_identified_increment"
    api.create_table(table, num_shards=1)
    (group,) = api.get_table(table)["shards"]
    api.batch_write(
        table,
        inserts={"source": {"counter": 0, "links": ["target"]}, "target": {}},
        sync_level="write",
    )
    original = {"Idempotency-Key": f"{group}:lost-increment"}
    fresh = {"Idempotency-Key": f"{group}:next-increment"}
    batch = _increment(1)

    def submit(headers, payload):
        # restart_server replaces the session, so resolve it for each attempt.
        return api.s.post(
            f"{api.url}/tables/{table}/batch", headers=headers, json=payload, timeout=30
        )

    lost = withhold_batch_reply(api.s, api.url, table, batch, headers=original)
    assert lost.status_code == 201, lost.text
    receipt = lost.json()
    assert receipt["status"] == "committed" and receipt["transformed"] == 1
    api.restart_server()
    assert list(api.get_table(table)["shards"]) == [group]
    row, version = api.lookup_key_with_version(table, "source")
    assert row == {"counter": 1, "links": ["target"]}
    assert version is not None

    replay = submit(original, batch)
    assert replay.status_code == 201, replay.text
    assert replay.json() == receipt
    assert api.lookup_key_with_version(table, "source") == (row, version)

    collision = submit(original, _increment(8))
    assert collision.status_code == 409, collision.text
    assert collision.text == "Idempotency-Key was already used for a different batch"
    wrong_group = int(group) - 1 if int(group) > 1 else 2
    misrouted = submit({"Idempotency-Key": f"{wrong_group}:lost-increment"}, batch)
    assert misrouted.status_code == 409, misrouted.text
    assert misrouted.text == "batch transaction conflicted"
    for level in ("propose", "full_index"):
        rejected = submit(fresh, {**batch, "sync_level": level})
        assert rejected.status_code == 400, rejected.text
        assert "sync_level=write" in rejected.text
    assert api.lookup_key_with_version(table, "source") == (row, version)

    # The standalone catalog supports ordinary graph indexes. Installing one
    # must preserve the decision made before the graph existed.
    api.create_index(
        table,
        "links",
        {"type": "graph", "edge_types": [{"name": "link", "field": "links"}]},
    )
    assert wait_until(
        lambda: ready_index_status(api.get_index(table, "links"), until="queryable"),
        timeout_s=60,
        interval_s=0.25,
        retry_not_found=True,
    ), api.get_index(table, "links")
    replay = submit(original, batch)
    assert replay.status_code == 201, replay.text
    assert replay.json() == receipt
    assert api.lookup_key_with_version(table, "source") == (row, version)

    # Invalid guarantees did not reserve this key. One new increment commits
    # and neither receipt can change the resulting document on replay.
    accepted = submit(fresh, batch)
    assert accepted.status_code == 201, accepted.text
    updated, next_version = api.lookup_key_with_version(table, "source")
    assert updated == {"counter": 2, "links": ["target"]}
    assert next_version is not None and next_version != version
    for headers, expected in ((fresh, accepted.json()), (original, receipt)):
        replay = submit(headers, batch)
        assert replay.status_code == 201, replay.text
        assert replay.json() == expected
        assert api.lookup_key_with_version(table, "source") == (updated, next_version)
