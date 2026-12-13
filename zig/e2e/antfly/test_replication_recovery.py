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

"""Run the standby document recovery workload against both distributed engines."""

import requests
import test_backup_restore as backups
from helpers import wait_until
from replication_recovery_workload import (
    DELETED_KEYS,
    INITIAL_ROWS,
    UPDATED_ROWS,
    assert_recovery_index,
    assert_workload_state,
    create_recovery_index,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


@backups.both_replication_backends
def test_document_mutations_survive_cold_catalog_and_data_quorums(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "replication_recovery"
    survivors = (1, 2)
    cluster._enroll_store_roots()
    with requests.Session() as session:
        definition = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        table_id = int(definition["table_id"])
        receipt = backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=INITIAL_ROWS
        )
        assert receipt is not None and receipt["status"] == "committed", receipt
        assert_workload_state(
            session, cluster.data_api_urls[0], table, table_id, rows=INITIAL_ROWS
        )
        create_recovery_index(session, cluster.data_api_urls[0], table)
        assert_recovery_index(
            session,
            cluster.data_api_urls[0],
            table,
            expected={"first": ["doc:first"], "delete": ["doc:deleted"]},
        )
        receipt = backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=UPDATED_ROWS, deletes=DELETED_KEYS
        )
        assert receipt is not None and receipt["status"] == "committed", receipt

        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        for voter in survivors:
            assert_workload_state(
                session,
                cluster.data_api_urls[voter],
                table,
                table_id,
                rows=UPDATED_ROWS,
                deleted_keys=DELETED_KEYS,
            )
            assert_recovery_index(
                session,
                cluster.data_api_urls[voter],
                table,
                expected={"updated": ["doc:first"], "delete": []},
            )
