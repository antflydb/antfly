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

import base64
import os
import re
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


def _check_ranked(
    session, endpoint, table, groups, rows, floor, *, during_copy=False, successor=None
):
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
    if during_copy and response.status_code == 503:
        # A sealed participant may temporarily refuse a new statement. It
        # must never return a partial result or issue a revision token.
        error = response.json()
        assert set(error) == {"code", "message", "retryable"}, error
        assert error["retryable"] is True and error["code"] in (
            "distributed_query_unavailable",
            "standby_read_unavailable",
            "read_requires_primary",
            "storage_read_temporarily_unavailable",
            "index_rebuilding",
        ), error
        return
    assert response.status_code == 200, response.text[:256]
    result, issue = hourly_query_result(response.json())
    assert issue is None and result["status"] == 200, (issue, response.text[:256])
    assert result["live_read"] and not result.get("remote_snapshot")
    actual = {item["group_id"] for item in result["shard_reads"]}
    assert actual == groups or actual == successor, actual
    statement_read_time(result, len(actual), "at_least", minimum=minimum)
    hits = result["hits"]["hits"]
    assert exact_hourly_total(result, len(rows)), result["hits"]["total"]
    assert [(hit["_id"], hit["_sort"], hit["_source"]) for hit in hits] == [
        (key, [key], rows[key]) for key in sorted(rows)
    ]


@pytest.fixture(autouse=True)
def merge_page_faults(tmp_path, monkeypatch):
    # The cluster fixture copies the environment at startup. Even when both
    # cases are enabled, each test creates only its own marker at admission.
    markers = {}
    for fault, flag in (
        ("hold", "ANTFLY_TEST_HOLD_MERGE_PAGE"),
        ("ineligible", "ANTFLY_TEST_INELIGIBLE_MERGE_PAGE"),
        ("receipt", "ANTFLY_TEST_HOLD_MERGE_RECEIPT"),
    ):
        if os.getenv(flag) == "1":
            markers[fault] = (tmp_path / f"{fault}-merge-page").resolve()
            monkeypatch.setenv(flag, str(markers[fault]))
    try:
        yield markers
    finally:
        for marker in markers.values():
            marker.unlink(missing_ok=True)


_PAGE_FAULT = re.compile(
    rb"ordered merge page (held|ineligible|stale-vector) table=(\d+) donor=(\d+) index=(\d+) cursor_bytes=(\d+)\b"
)


def _page_witness(cluster, table_id, donor, cursor_bytes, *, event=b"held", index=None):
    return _merge_event(
        cluster, _PAGE_FAULT, event, table_id, donor, index, (cursor_bytes,)
    )


_RECEIPT_FAULT = re.compile(
    rb"ordered merge receipt (held) table=(\d+) receiver=(\d+) index=(\d+)\b"
)


def _merge_event(cluster, pattern, event, table_id, group, index=None, suffix=()):
    # Start at the current end of each log so that a new metadata owner
    # cannot pass on the previous owner's observations.
    offsets = {path: path.stat().st_size for path in cluster.data_log_paths}

    def poll():
        nonlocal index
        seen = False
        for path, offset in offsets.items():
            with path.open("rb") as log:
                log.seek(offset)
                for line in log:
                    if not line.endswith(b"\n"):
                        break
                    offsets[path] += len(line)
                    match = pattern.search(line)
                    if not match:
                        continue
                    assert match[1] == event, match[1]
                    evidence = tuple(map(int, match.groups()[1:]))
                    if index is None:
                        index = evidence[2]
                    assert index > 0
                    assert evidence == (table_id, group, index, *suffix), evidence
                    seen = True
        return index if seen else None

    return poll


@backups.both_replication_backends
@pytest.mark.parametrize(
    ("donor_left", "split_first"),
    [
        pytest.param(True, False, id="left"),
        pytest.param(False, False, id="right-lost-ack"),
        pytest.param(True, True, id="split-receiver"),
        pytest.param(False, True, id="split-donor-lost-ack"),
    ],
)
def test_statement_merge_survives_cold_quorums(
    three_by_three_backup_cluster, donor_left, split_first
):
    _exercise_merge(three_by_three_backup_cluster, donor_left, split_first=split_first)


@pytest.mark.skipif(
    os.getenv("ANTFLY_TEST_HOLD_MERGE_PAGE") != "1",
    reason="set ANTFLY_TEST_HOLD_MERGE_PAGE=1 with -Dstatement-test-faults=true -Dstatement-terminal-trace=true",
)
@backups.both_replication_backends
@pytest.mark.parametrize("donor_left", [True, False], ids=["one-page", "multi-page"])
def test_statement_merge_resumes_after_metadata_owner_loss(
    three_by_three_backup_cluster, donor_left, merge_page_faults
):
    _exercise_merge(
        three_by_three_backup_cluster, donor_left, hold=merge_page_faults["hold"]
    )


@pytest.mark.skipif(
    os.getenv("ANTFLY_TEST_INELIGIBLE_MERGE_PAGE") != "1",
    reason="set ANTFLY_TEST_INELIGIBLE_MERGE_PAGE=1 with -Dstatement-test-faults=true -Dstatement-terminal-trace=true",
)
@backups.both_replication_backends
def test_statement_merge_rolls_back_ineligible_page(
    three_by_three_backup_cluster, merge_page_faults
):
    _exercise_merge(
        three_by_three_backup_cluster,
        donor_left=False,
        ineligible=merge_page_faults["ineligible"],
    )


@pytest.mark.skipif(
    os.getenv("ANTFLY_TEST_HOLD_MERGE_RECEIPT") != "1",
    reason="requires a server built with statement test faults",
)
@backups.both_replication_backends
def test_statement_merge_recovers_split_receiver_before_publication(
    three_by_three_backup_cluster, merge_page_faults
):
    _exercise_merge(
        three_by_three_backup_cluster,
        donor_left=True,
        split_first=True,
        receipt=merge_page_faults["receipt"],
    )


def _exercise_merge(
    cluster, donor_left, *, split_first=False, hold=None, ineligible=None, receipt=None
):
    fault = hold or ineligible
    lost_ack = fault is None and not donor_left
    table = f"timeline_merge_{time.time_ns()}"
    with requests.Session() as session:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 2 if split_first else 3}
        )
        if split_first:
            # Both siblings retain the original ordinal namespace. Exercise
            # the new physical root as donor and as receiver.
            initial_pair = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=2),
                timeout_s=90,
            )
            assert initial_pair, cluster.debug_logs()
            backups._admit_table_split(
                session,
                cluster.metadata_admin_urls,
                cluster.metadata_snapshot_response,
                cluster.last_metadata_snapshots[0],
                initial_pair[0],
                "3",
                route=cluster.wait_for_metadata_work_owner(),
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
        if split_first:
            assert left in initial_pair[1] and third in initial_pair[1]
            assert right not in initial_pair[1] and before[right][0] == "3"
        after = {
            receiver: (before[left][0], before[right][1]),
            third: before[third],
        }
        # Put live rows in each parent and a nonparticipant. A missing or
        # duplicated text projection must also be visible after recovery.
        right_prefix = "4" if split_first else "8"
        rows = {
            "0:left": {"title": "bridge left"},
            "0:remove": {"title": "bridge remove left"},
            f"{right_prefix}:right": {"title": "bridge right"},
            f"{right_prefix}:remove": {"title": "bridge remove right"},
            "z:other": {"title": "bridge unrelated"},
        }
        for key, group in zip(rows, (left, left, right, right, third), strict=True):
            start, end = before[group]
            assert start <= key and (end is None or key < end), before
        if fault is not None:
            if not donor_left:
                # 257 donor rows span 128 + 128 + 1. Give the first page's
                # last key a unique length so its redacted cursor identifies it.
                for n in range(255):
                    key = f"8:page:{n:04d}" + (":page-boundary" if n == 127 else "")
                    rows[key] = {"title": f"bridge copied {n}"}
            start, end = before[donor]
            keys = sorted(key for key in rows if start <= key < end)
            assert len(keys) == (2 if donor_left else 257)
            boundary = keys[:128][-1]
            cursor_bytes = len(base64.b64encode(boundary.encode()))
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
            if ineligible is not None:
                assert not published, "ineligible prefix was published"
            # Donor retirement and expansion of the receiver are atomic.
            assert backups._placement_rosters(snapshot, groups) == {
                group: voters if group in cover else set() for group in groups
            }
            matching = [
                item
                for item in snapshot["merge_transitions"]
                if int(item["transition_id"]) == transition
                or int(item["donor_group_id"]) in groups
                or int(item["receiver_group_id"]) in groups
            ]
            if not matching:
                # Publication may already have retired the terminal row.
                return "finalized" if published else None
            (record,) = matching
            assert all(record[key] == value for key, value in nomination.items())
            assert record.get("online") is None, record
            if ineligible is not None and record["phase"] in (
                "rolling_back",
                "rolled_back",
            ):
                assert record["rollback_reason"] == "statement merge cancelled", record
                return record["phase"]
            assert record.get("rollback_reason") is None, record
            if published:
                assert record["phase"] == "finalized", record
            else:
                assert record["phase"] in ("prepare", "cutover_pending"), record
            return record["phase"]

        route = cluster.wait_for_metadata_work_owner()
        discarded = False

        def nominate(index, intent, timeout):
            url = cluster.metadata_admin_urls[index]
            return session.post(
                f"{url}/internal/v1/tables/{physical}/merge",
                headers=backups.internal_service_headers(),
                json=intent,
                timeout=timeout,
            )

        def submit(remaining):
            nonlocal route, discarded
            assert not discarded, "a lost acknowledgement must never replay the POST"
            cluster.assert_processes_alive()
            index = route
            route = (route + 1) % len(cluster.metadata_admin_urls)
            response = nominate(index, nomination, min(20, remaining))
            if lost_ack and response.status_code == 202:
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
            return observe(backups._check_response(response)) is not None

        if fault is not None:
            poll_page = _page_witness(
                cluster,
                table_id,
                donor,
                cursor_bytes,
                event=b"ineligible" if ineligible is not None else b"held",
            )
            fault.touch(exist_ok=False)
        if receipt is not None:
            poll_receipt = _merge_event(
                cluster, _RECEIPT_FAULT, b"held", table_id, receiver
            )
            receipt.touch(exist_ok=False)
        backups._admit_metadata_transition(submit, accepted)
        if lost_ack:
            assert discarded
            # Interrupt the metadata work loop before waiting for publication.
            cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))

        surviving = set(after)

        def observations(offline=None):
            cluster.assert_processes_alive(offline_metadata=offline)
            snapshots = cluster.metadata_snapshots(
                request_timeout_s=3, annotate_names=False
            )
            return [
                "unavailable" if view is None else observe(view)
                for index, view in enumerate(snapshots)
                if index != offline
            ]

        def published_everywhere(offline=None):
            states = observations(offline)
            return all(state == "finalized" for state in states)

        if receipt is not None:
            installed_at = wait_until(poll_receipt, timeout_s=180, interval_s=0.25)
            assert installed_at, cluster.debug_logs()
            assert "finalized" not in observations()
            # Crash every data voter before returning the receipt. Neither
            # cached public-serving state nor an existing leader can help.
            cluster.restart_cold_majority(metadata=False, voters=(0, 1, 2))
            replay = _merge_event(
                cluster, _RECEIPT_FAULT, b"held", table_id, receiver, installed_at
            )
            assert wait_until(replay, timeout_s=180, interval_s=0.25), (
                cluster.debug_logs()
            )
            assert "finalized" not in observations()
            receipt.unlink()

        if ineligible is not None:
            rejected_index = None

            def rolled_back():
                nonlocal rejected_index
                rejected_index = poll_page() or rejected_index
                # A terminal row can be reclaimed before the first poll.
                # Require evidence of the durable prefix and a complete
                # original cover on every voter, never an unreachable voter.
                states = observations()
                return rejected_index and all(state is None for state in states)

            assert wait_until(rolled_back, timeout_s=180, interval_s=0.25), (
                cluster.debug_logs()
            )
            ineligible.unlink()
            rosters = {group: voters for group in groups}

            def check_parents():
                # Read each voter's complete primary keyspace directly. A
                # routed query could otherwise hide stray donor documents.
                backups._verify_voter_ranges(cluster, original, rows, rosters)
                instant = backups._restored_split_statement(
                    session, cluster.data_api_urls[0], table, groups, rows, floor=floor
                )
                _check_ranked(
                    session, cluster.data_api_urls[1], table, groups, rows, instant
                )
                return instant

            floor = check_parents()

            # Both parents must accept one atomic write. Mutate the staged
            # boundary and delete a copied key to expose reuse of stale data.
            changes = {
                "0:after-rollback": {"title": "bridge receiver after rollback"},
                boundary: {"title": "bridge donor after rollback"},
            }
            remove = "8:page:0000"
            backups._batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=changes,
                deletes=(remove,),
                sync_level="full_index",
            )
            previous = rows
            rows = {**previous, **changes}
            del rows[remove]
            floor = backups._restored_split_statement(
                session,
                cluster.data_api_urls[2],
                table,
                groups,
                rows,
                floor=floor,
                previous=previous,
            )

            cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))
            cluster.restart_cold_majority(metadata=False, voters=(0, 1, 2))
            assert (
                wait_until(
                    lambda: cluster.fully_replicated_topology(table), timeout_s=90
                )
                == original
            ), cluster.debug_logs()
            assert wait_until(rolled_back, timeout_s=60), cluster.debug_logs()
            floor = check_parents()

            # Nominate the same pair under a fresh identity after the cold
            # release. The next copy must include the post-rollback writes.
            ineligible = None
            transition += 1
            nomination = dict(nomination, transition_id=transition)
            route = cluster.wait_for_metadata_work_owner()
            backups._admit_metadata_transition(submit, accepted)

        if hold is not None:

            def probe(endpoint, *, successor=None):
                _check_ranked(
                    session,
                    cluster.data_api_urls[endpoint],
                    table,
                    groups,
                    rows,
                    floor,
                    during_copy=True,
                    successor=successor,
                )

            def staged(offline=None):
                states = observations(offline)
                assert "finalized" not in states, states
                if all(state == "cutover_pending" for state in states):
                    return poll_page()
                return None

            # A nonempty cursor is issued only after a replicated page has
            # been applied at the receiver. The small case pauses before the
            # final empty page, the large case before the second of three.
            index = wait_until(staged, timeout_s=120, interval_s=0.25)
            assert index, cluster.debug_logs()
            probe(0)
            owner = cluster.wait_for_metadata_work_owner()
            victim = cluster.metadata_procs[owner]
            assert victim.poll() is None
            victim.kill()
            victim.wait(timeout=10)
            probe(2)
            replacement = cluster.wait_for_metadata_work_owner(timeout_s=60)
            assert replacement != owner
            poll_page()  # Check outstanding attempts, then require fresh evidence.
            poll_page = _page_witness(
                cluster, table_id, donor, cursor_bytes, index=index
            )
            assert (
                wait_until(lambda: staged(owner), timeout_s=120, interval_s=0.25)
                == index
            ), cluster.debug_logs()

            # The new worker must acknowledge the same durable request.
            # Reusing its identity for a reversed pair must fail closed.
            retry = nominate(replacement, nomination, 20)
            assert retry.status_code == 202, retry.text[:256]
            reversed_pair = dict(
                nomination, donor_group_id=receiver, receiver_group_id=donor
            )
            conflict = nominate(replacement, reversed_pair, 20)
            assert conflict.status_code == 409, conflict.text[:256]
            assert conflict.text.strip() == "merge already in progress"
            poll_page()
            probe(1)
            assert (
                wait_until(lambda: staged(owner), timeout_s=60, interval_s=0.25)
                == index
            ), cluster.debug_logs()
            hold.unlink()

            def published_on_survivors():
                ready = published_everywhere(owner)
                probe(2, successor=surviving)
                return ready

            assert wait_until(published_on_survivors, timeout_s=180, interval_s=0.25), (
                cluster.debug_logs()
            )
            cluster.restart_crashed_node(metadata=True, index=owner)

        assert wait_until(published_everywhere, timeout_s=180, interval_s=0.25), (
            cluster.debug_logs()
        )
        floor = backups._restored_split_statement(
            session, cluster.data_api_urls[0], table, surviving, rows, floor=floor
        )
        _check_ranked(session, cluster.data_api_urls[1], table, surviving, rows, floor)

        backups._verify_voter_ranges(
            cluster, (table_id, surviving), rows, {group: voters for group in surviving}
        )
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
                assert observe(backups._check_response(reply)) == "finalized"
            return True

        assert wait_until(recovered, timeout_s=60), cluster.debug_logs()
        first, second = cluster.data_api_urls[:2]
        floor = backups._restored_split_statement(
            session, second, table, surviving, rows, floor=floor
        )
        _check_ranked(session, first, table, surviving, rows, floor)

        changes = {
            "0:left": {"title": "bridge updated left"},
            f"{right_prefix}:right": {"title": "bridge updated right"},
            "z:other": {"title": "bridge updated other"},
        }
        if fault is not None and not donor_left:
            changes[boundary] = {"title": "bridge updated copied boundary"}
        deleted = ("0:remove", f"{right_prefix}:remove")
        updated = {**rows, **changes}
        for key in deleted:
            del updated[key]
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
            session, first, table, surviving, updated, floor=floor, previous=rows
        )
        _check_ranked(session, second, table, surviving, updated, latest)
        assert wait_until(recovered, timeout_s=30), cluster.debug_logs()
