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

import secrets
import time

import pytest
import requests
import test_backup_restore as backups
from helpers import wait_until
from test_cdc import _exercise_partitioned_changefeed
from test_standalone_trusted_principal import _token

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


@pytest.fixture
def distributed_feed_principal(monkeypatch):
    secret = secrets.token_hex(32)
    issuer = "antfly-e2e-changefeed"
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secret)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", issuer)
    return _token(secret, admin=True, issuer=issuer, subject="user:changefeed-reader")


@backups.both_replication_backends
def test_distributed_changefeed_replays_snapshot_after_cold_voters(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"multi_partition_feed_{time.time_ns()}"
    with requests.Session() as client:
        client.headers["X-Antfly-Trusted-Principal"] = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 3}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()

        def cold_restart():
            for process in cluster.data_procs:
                process.kill()
            for process in cluster.data_procs:
                process.wait(timeout=10)
            for index in range(len(cluster.data_procs)):
                cluster.restart_crashed_node(metadata=False, index=index)
            return cluster.data_api_urls[1]

        _exercise_partitioned_changefeed(
            client, cluster.data_api_urls[0], table, cluster.debug_logs, cold_restart
        )
