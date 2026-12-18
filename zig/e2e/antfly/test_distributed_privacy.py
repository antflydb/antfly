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

"""Replicated privacy policy, discovery, and findings through public gateways."""

import pytest
import requests
from helpers import read_committed_document, wait_until
from test_backup_restore import both_replication_backends
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_privacy import _assert_empty_privacy_and_null_source

three_by_three_backup_cluster = _cluster_fixture


@both_replication_backends
@pytest.mark.parametrize("mode", ["monitor", "redact_for_search_and_ai"])
def test_distributed_privacy_scan_survives_cold_majorities(
    three_by_three_backup_cluster, replicated_api, mode
):
    cluster = three_by_three_backup_cluster
    table, saved = _assert_empty_privacy_and_null_source(
        replicated_api, mode, hosted=True
    )
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    reader = type(replicated_api)(replicated_api.s, cluster.data_api_urls[1], None)
    scoped = f"/databases/default/namespaces/public/tables/{table}"
    assert read_committed_document(reader, scoped + "/documents/null")["body"] is None
    path = scoped + "/privacy"

    def recovered():
        result = reader.get(path)
        assert result["policy_version"] == saved["policy_version"]
        coverage = result["coverage"]
        return (
            coverage
            if coverage.get("available") and coverage.get("current") == 1
            else None
        )

    coverage = wait_until(recovered, timeout_s=45)
    assert coverage and coverage["total"] == 1 and coverage["failed"] == 0, (
        cluster.debug_logs()
    )
    assert reader.get(f"{path}/scans/{saved['scan_id']}")["phase"] == "succeeded"
    assert reader.get(path + "/findings")["findings"] == []
    assert reader.post(path + "/findings", {"limit": 1})["findings"] == []

    # A quorum can serve reads before it assigns a worker. Wait for the
    # assignment so that the non-idempotent scan is submitted exactly once.
    if cluster.backend == "quepaxa":
        owner = wait_until(
            cluster.quepaxa_metadata_work_owner_once,
            timeout_s=30,
            ready_when=lambda index: index is not None,
        )
    else:
        owner = cluster.metadata_leader_id(timeout_s=30)
    assert owner is not None, cluster.debug_logs()
    if cluster.backend == "quepaxa":
        # These routes share a listener with user-facing job operations.
        # A bare request must never reach the policy or scan handler.
        control = (
            f"{cluster.metadata_admin_urls[owner]}/internal/v1/tables/{table}/privacy"
        )
        for method, url in (("PUT", control), ("POST", control + "/scans")):
            denied = requests.request(method, url, json={}, timeout=5)
            assert denied.status_code in (401, 403), denied.text[:500]

    short = f"/tables/{table}/privacy"
    assert reader.post(short + "/findings", {"limit": 1})["findings"] == []
    policy = {"mode": mode, "fields": ["body"]}
    preview = reader.post(
        path + "/preview", {"policy": policy, "sample": {"keys": ["null"]}}
    )
    assert preview["policy_version"] == saved["policy_version"], preview
    assert reader.get(short)["etag"] == saved["etag"]

    # Cross the inline cursor limit to exercise the new owner's replicated
    # checkpoint store. The boundary sorts before the existing document.
    # Submit through one address and observe the same job through the other.
    submit = short if mode == "monitor" else path
    restarted = reader.post(submit + "/scans", {"limit": 1, "from_key": "a" * 8192})
    assert "from_key" not in restarted
    assert restarted["scan_id"] != saved["scan_id"]

    def completed():
        scan = reader.get(f"{path}/scans/{restarted['scan_id']}")
        assert "from_key" not in scan
        assert scan["phase"] not in ("failed", "superseded"), scan
        return scan["phase"] == "succeeded"

    assert wait_until(completed, timeout_s=45), (
        reader.get(f"{path}/scans/{restarted['scan_id']}"),
        cluster.debug_logs(),
    )

    # Staging a checkpoint and advancing progress preserve the policy ETag.
    current = reader.get(path)
    assert current["etag"] == saved["etag"]
    for etag, expected in (('"stale"', 412), (current["etag"], 202)):
        response = reader.s.put(
            reader.url + path, json=policy, headers={"If-Match": etag}, timeout=30
        )
        assert response.status_code == expected, response.text[:500]
    assert reader.get(path)["policy_version"] == saved["policy_version"]
