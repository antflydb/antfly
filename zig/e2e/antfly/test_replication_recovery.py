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
    assert_strong_document_reads_unavailable,
    assert_strong_scan,
    assert_workload_state,
    create_recovery_index,
    withhold_batch_reply,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


def _withhold_identified_reply(session, cluster, table, table_id):
    catalog = cluster.metadata_snapshot(0, request_timeout_s=5)
    (group_id,) = (
        shard["group_id"]
        for shard in catalog["ranges"]
        if int(shard["table_id"]) == table_id
    )
    headers = {"Idempotency-Key": f"{group_id}:lost-document-reply"}
    identified_batch = {
        "sync_level": "write",
        "inserts": {"doc:first": {"title": "first intermediate"}},
    }
    response = withhold_batch_reply(
        session, cluster.data_api_urls[0], table, identified_batch, headers=headers
    )
    assert response.status_code == 201, (response.text, cluster.debug_logs())
    receipt = response.json()
    assert receipt["status"] == "committed", receipt
    return headers, identified_batch, receipt


def _assert_identified_replay(session, cluster, voter, table, identified_reply):
    headers, identified_batch, original_receipt = identified_reply
    batch_url = f"{cluster.data_api_urls[voter]}/tables/{table}/batch"
    replay = session.post(batch_url, headers=headers, json=identified_batch, timeout=30)
    assert replay.status_code == 201, (replay.text, cluster.debug_logs())
    assert replay.json() == original_receipt, (replay.text, original_receipt)

    conflict = session.post(
        batch_url,
        headers=headers,
        json={
            **identified_batch,
            "inserts": {"doc:first": {"title": "conflict"}},
        },
        timeout=30,
    )
    assert conflict.status_code == 409, (conflict.text, cluster.debug_logs())
    assert conflict.text == "Idempotency-Key was already used for a different batch"


@backups.both_replication_backends
def test_document_mutations_survive_cold_catalog_and_data_quorums(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "replication_recovery"
    survivors = (1, 2)
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {"title": {"type": "string"}},
                    "required": ["title"],
                }
            }
        },
    }
    statement = f'SELECT "title" FROM "{table}" ORDER BY "title"'

    def read_sql(session, voter):
        return session.post(
            f"{cluster.data_api_urls[voter]}/sql",
            json={"statement": statement},
            headers={"X-Antfly-Timeout-Ms": "5000"},
            timeout=10,
        )

    def assert_sql_rows(session, voter, rows):
        reply = read_sql(session, voter)
        assert reply.status_code == 200, (reply.url, reply.text)
        titles = sorted(row["title"] for row in rows.values())
        assert reply.json()["rows"] == [[title] for title in titles], reply.text

    cluster._enroll_store_roots()
    with requests.Session() as session:
        definition = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": schema}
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
        assert_sql_rows(session, 0, INITIAL_ROWS)
        # The ordinary Raft fixture has no identified document write capability.
        identified_reply = None
        if cluster.backend == "quepaxa":
            identified_reply = _withhold_identified_reply(
                session, cluster, table, table_id
            )

        create_recovery_index(session, cluster.data_api_urls[0], table)
        assert_recovery_index(
            session,
            cluster.data_api_urls[0],
            table,
            expected={"first": ["doc:first"], "delete": ["doc:deleted"]},
        )

        response = withhold_batch_reply(
            session,
            cluster.data_api_urls[0],
            table,
            {
                "sync_level": "write",
                "inserts": UPDATED_ROWS,
                "deletes": list(DELETED_KEYS),
            },
        )
        assert response.status_code == 201, (response.text, cluster.debug_logs())
        assert response.json()["status"] == "committed", response.text

        # Keep the metadata quorum running while removing the data quorum.
        # A reachable data voter must reject strong reads on the retained rows.
        for process in cluster.data_procs[:2]:
            process.kill()
        for process in cluster.data_procs[:2]:
            process.wait(timeout=10)
        assert_strong_document_reads_unavailable(
            session, cluster.data_api_urls[2], table, "doc:first"
        )

        sql_unavailable = read_sql(session, 2)
        error = sql_unavailable.json()
        # A caller deadline may expire while admission waits for quorum.
        assert sql_unavailable.status_code in (503, 504) or (
            sql_unavailable.status_code == 400 and error.get("code") == "57014"
        ), sql_unavailable.text
        assert "rows" not in error, sql_unavailable.text

        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        for voter in survivors:
            if identified_reply is not None:
                _assert_identified_replay(
                    session, cluster, voter, table, identified_reply
                )
            assert_workload_state(
                session,
                cluster.data_api_urls[voter],
                table,
                table_id,
                rows=UPDATED_ROWS,
                deleted_keys=DELETED_KEYS,
            )
            assert_sql_rows(session, voter, UPDATED_ROWS)
            assert_strong_scan(
                session, cluster.data_api_urls[voter], table, UPDATED_ROWS
            )
            assert_recovery_index(
                session,
                cluster.data_api_urls[voter],
                table,
                expected={"updated": ["doc:first"], "delete": [], "intermediate": []},
            )
