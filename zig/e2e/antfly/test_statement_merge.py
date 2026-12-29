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

"""Verify the published statement timeline through a live two-parent merge."""

import time
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
from helpers import wait_until
from test_hourly_statement import (
    exact_hourly_total,
    hourly_query_result,
    statement_read_time,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


def _bounds(snapshot, table_id):
    ranges = [row for row in snapshot["ranges"] if int(row["table_id"]) == table_id]
    result = {
        int(row["group_id"]): (row["start_key"], row["end_key"]) for row in ranges
    }
    assert len(result) == len(ranges), "duplicate serving group"
    return result


def _definition(snapshot, table_id):
    (table,) = (row for row in snapshot["tables"] if int(row["table_id"]) == table_id)
    assert table["requires_statement_timeline"] is True
    assert table["statement_timeline"]["activation_epoch"] > 0
    return table


def _check_ranked(session, endpoint, table, groups, rows, floor):
    """Prove the text index, ordering and projected bodies use the new cover."""
    minimum, token = floor
    response = session.post(
        f"{endpoint}/tables/{table}/query",
        json={
            "full_text_search": {"match": "bridge", "field": "title"},
            "order_by": [{"field": "_id"}],
            "limit": len(rows) + 1,
            "profile": True,
            "consistency": {"mode": "at_least", "minimum_revision_token": token},
        },
        timeout=30,
    )
    assert response.status_code == 200, response.text[:256]
    result, issue = hourly_query_result(response.json())
    assert issue is None and result["status"] == 200, (issue, response.text[:256])
    assert result["live_read"] and not result.get("remote_snapshot")
    statement_read_time(result, len(groups), "at_least", minimum=minimum)
    assert {item["group_id"] for item in result["shard_reads"]} == groups
    hits = result["hits"]["hits"]
    assert exact_hourly_total(result, len(rows)), result["hits"]["total"]
    assert [(hit["_id"], hit["_sort"], hit["_source"]) for hit in hits] == [
        (key, [key], rows[key]) for key in sorted(rows)
    ]


@backups.both_replication_backends
@pytest.mark.parametrize("donor_left", [True, False], ids=["left", "right-lost-ack"])
def test_statement_merge_survives_cold_quorums(
    three_by_three_backup_cluster, donor_left
):
    cluster = three_by_three_backup_cluster
    table = f"timeline_merge_{time.time_ns()}"
    with requests.Session() as session:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 3}
        )
        original = wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        )
        assert original, cluster.debug_logs()
        table_id, groups = original
        initial = cluster.last_metadata_snapshots[0]
        definition = _definition(initial, table_id)
        before = _bounds(initial, table_id)
        left, right, third = sorted(groups, key=lambda group: before[group][0])
        donor, receiver = (left, right) if donor_left else (right, left)
        assert before[left][1] == before[right][0]
        after = {
            receiver: (before[left][0], before[right][1]),
            third: before[third],
        }
        # Put live rows in each parent and a nonparticipant. A missing or
        # duplicated text projection must also be visible after recovery.
        rows = {
            "0:left": {"title": "bridge left"},
            "0:remove": {"title": "bridge remove left"},
            "8:right": {"title": "bridge right"},
            "8:remove": {"title": "bridge remove right"},
            "z:other": {"title": "bridge unrelated"},
        }
        for key, group in zip(rows, (left, left, right, right, third), strict=True):
            start, end = before[group]
            assert start <= key and (end is None or key < end), before
        backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=rows, sync_level="full_index"
        )
        # Carry the pre-merge token through cutover. A physical revision
        # vector tied to the retired group cannot satisfy a successor read.
        floor = backups._restored_split_statement(
            session, cluster.data_api_urls[2], table, groups, rows, previous={}
        )
        _check_ranked(session, cluster.data_api_urls[2], table, groups, rows, floor)

        transition = time.time_ns()
        nomination = {
            "transition_id": transition,
            "donor_group_id": donor,
            "receiver_group_id": receiver,
            "allow_doc_identity_reassignment": True,
        }
        physical = quote(definition["name"], safe="")
        voters = set(cluster.data_node_ids)

        def observe(snapshot):
            current = _definition(snapshot, table_id)
            assert current["statement_timeline"] == definition["statement_timeline"]
            cover = _bounds(snapshot, table_id)
            assert cover in (before, after), cover
            published = cover == after
            # Donor retirement and expansion of the receiver are atomic.
            assert backups._placement_rosters(snapshot, groups) == {
                group: voters if group in cover else set() for group in groups
            }
            matching = [
                item
                for item in snapshot["merge_transitions"]
                if int(item["donor_group_id"]) in groups
                or int(item["receiver_group_id"]) in groups
            ]
            if matching:
                (record,) = matching
                assert all(record[key] == value for key, value in nomination.items())
                assert record.get("online") is None, record
                assert record.get("rollback_reason") is None, record
                if published:
                    assert record["phase"] == "finalized", record
                else:
                    assert record["phase"] in ("prepare", "cutover_pending"), record
            return bool(matching) or published, published

        route = cluster.wait_for_metadata_work_owner()
        discarded = False

        def submit(remaining):
            nonlocal route, discarded
            assert not discarded, "a lost acknowledgement must never replay the POST"
            cluster.assert_processes_alive()
            url = cluster.metadata_admin_urls[route]
            route = (route + 1) % len(cluster.metadata_admin_urls)
            response = session.post(
                f"{url}/internal/v1/tables/{physical}/merge",
                headers=backups.internal_service_headers(),
                json=nomination,
                timeout=min(20, remaining),
            )
            if not donor_left and response.status_code == 202:
                # Drop the actual success at the caller boundary. Recovery
                # must observe the admitted pair or its exact successor.
                response.close()
                discarded = True
                raise requests.ConnectionError("lost merge acknowledgement")
            return response

        def accepted(remaining):
            nonlocal route
            cluster.assert_processes_alive()
            index = route
            route = (route + 1) % len(cluster.metadata_admin_urls)
            response = cluster.metadata_snapshot_response(
                index, request_timeout_s=min(2, remaining)
            )
            if response.status_code in (502, 503, 504):
                return False
            return observe(backups._check_response(response))[0]

        backups._admit_metadata_transition(submit, accepted)
        if not donor_left:
            assert discarded
            # Interrupt the metadata work loop before waiting for publication.
            cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))

        def published_everywhere():
            cluster.assert_processes_alive()
            snapshots = cluster.metadata_snapshots(
                request_timeout_s=3, annotate_names=False
            )
            complete = [view is not None and observe(view)[1] for view in snapshots]
            return all(complete)

        assert wait_until(published_everywhere, timeout_s=180, interval_s=0.25), (
            cluster.debug_logs()
        )
        surviving = set(after)
        floor = backups._restored_split_statement(
            session, cluster.data_api_urls[0], table, surviving, rows, floor=floor
        )
        _check_ranked(session, cluster.data_api_urls[1], table, surviving, rows, floor)

        cluster.restart_cold_majority(metadata=True, voters=(1, 2))
        cluster.restart_cold_majority(metadata=False, voters=(0, 1))

        def recovered():
            cluster.assert_processes_alive(offline_metadata=0, offline_data=(2,))
            for index in (1, 2):
                try:
                    reply = cluster.metadata_snapshot_response(
                        index, request_timeout_s=3
                    )
                except (requests.ConnectionError, requests.Timeout):
                    return False
                if reply.status_code in (502, 503, 504):
                    return False
                assert observe(backups._check_response(reply))[1]
            return True

        assert wait_until(recovered, timeout_s=60), cluster.debug_logs()
        first, second = cluster.data_api_urls[:2]
        floor = backups._restored_split_statement(
            session, second, table, surviving, rows, floor=floor
        )
        _check_ranked(session, first, table, surviving, rows, floor)

        changes = {
            "0:left": {"title": "bridge updated left"},
            "8:right": {"title": "bridge updated right"},
            "z:other": {"title": "bridge updated other"},
        }
        deleted = ("0:remove", "8:remove")
        backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=changes,
            deletes=deleted,
            offline_metadata=0,
            offline_data=(2,),
        )
        latest = backups._restored_split_statement(
            session, first, table, surviving, changes, floor=floor, previous=rows
        )
        _check_ranked(session, second, table, surviving, changes, latest)
        assert wait_until(recovered, timeout_s=30), cluster.debug_logs()
