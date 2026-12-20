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

"""Opt-in recovery check with a raised reserve on a disposable local server."""

import os
import shutil
import tempfile
import time

import pytest
from conftest import finish_create_table
from test_hourly_statement import activated_read, enroll_local_owner


@pytest.fixture
def pressure_owner(request, monkeypatch):
    if os.getenv("ANTFLY_STATEMENT_PRESSURE") != "1":
        pytest.skip("requires an isolated local filesystem with stable free space")
    assert not os.getenv("ANTFLY_STATEFUL_URL")
    assert os.getenv("ANTFLY_E2E_STATEFUL_RAFT") == "1"
    assert os.getenv("ANTFLY_E2E_DISABLE_PROCESS_REUSE") == "1"
    # Set the reserve on this server only. Allocate scratch *after* startup
    # so that the only refusal under test is a real postings spill.
    assert os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE") == "hourly_activation"
    free = shutil.disk_usage(tempfile.gettempdir()).free
    assert free > 20 * 1024**3
    floor = free - 768 * 1024**2
    monkeypatch.setenv("ANTFLY_DISK_SAFETY_FLOOR_BYTES", str(floor))
    api = request.getfixturevalue("stateful_api")
    enroll_local_owner(api)
    return api, floor


def test_capacity_recovers_on_same_owner(pressure_owner):
    api, floor = pressure_owner
    name = "hourly_activation"
    table = f"/tables/{name}"
    finish_create_table(api, name, api._request("POST", table, {"num_shards": 16}))
    query = {
        "full_text_search": {"field": "body", "match": "bravo"},
        "limit": 5,
        "profile": True,
    }
    deadline = time.monotonic() + 90
    while True:
        probe = api.s.post(api.url + table + "/query", json=query, timeout=10)
        state = activated_read(probe, 16)
        if state == "active":
            break
        assert state == "legacy" and time.monotonic() < deadline, state
        time.sleep(0.25)
    # Small or repetitive batches can stay entirely in memory. Keep the
    # distinct terms on one range to force the scratch-backed path.
    rows = {
        f"00:{i}": {
            "body": "bravo" if i < 2 else " ".join(f"w{i}x{j}" for j in range(80))
        }
        for i in range(5000)
    }
    with tempfile.TemporaryFile() as scratch:
        for _ in range(1024):
            scratch.write(os.urandom(1024**2))
        scratch.flush()
        os.fsync(scratch.fileno())
        free = shutil.disk_usage(tempfile.gettempdir()).free
        assert 18 * 1024**3 < free < floor, (free, floor)
        result = api.s.post(
            api.url + table + "/batch",
            json={"inserts": rows, "sync_level": "full_index"},
            timeout=45,
        )
        assert result.status_code == 202, result.text[:180]
        assert result.json()["status"] == "committed_pending"
        # The public status cache is refreshed independently of the receipt.
        deadline = time.monotonic() + 45
        while True:
            status = api.get_index(name, "full_text_index_v0")["status"]
            if status.get("blocked_reason") == "CapacityUnavailable":
                break
            assert time.monotonic() < deadline, (
                status.get("total_indexed"),
                floor - shutil.disk_usage(tempfile.gettempdir()).free,
            )
            time.sleep(0.5)
        assert status["floor_shortfall_bytes"] > 0

        scratch.truncate(0)
        os.fsync(scratch.fileno())
    deadline = time.monotonic() + 15
    while shutil.disk_usage(tempfile.gettempdir()).free <= floor:
        assert time.monotonic() < deadline, "test volume did not recover its reserve"
        time.sleep(0.25)
    # No restart, replay notification, or second write.
    deadline = time.monotonic() + 60
    while True:
        status = api.get_index(name, "full_text_index_v0")["status"]
        if status["total_indexed"] == len(rows) and not status.get("blocked_reason"):
            break
        assert time.monotonic() < deadline, status
        time.sleep(0.5)

    response = api.s.post(
        api.url + table + "/query",
        json=query,
        timeout=10,
    )
    assert activated_read(response, 16) == "active"
    payload = response.json()
    page = payload.get("responses", [payload])[0]
    assert {h["_id"] for h in page["hits"]["hits"]} == {"00:0", "00:1"}
    assert "AsyncWorkerFailed" not in api.debug_logs()
