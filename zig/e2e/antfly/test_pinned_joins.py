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

"""Qualify native ranked joins on a local activated Raft cluster."""

import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Lock

import pytest
import requests
import test_backup_restore as backup
import test_online_merge_recovery as recovery
from helpers import wait_until
from test_hourly_failover import activation_errors
from test_hourly_statement import (
    activated_read,
    exact_hourly_total,
    hourly_query_result,
    record_tag_time,
    statement_read_time,
)

replicated_cluster = backup.three_by_three_backup_cluster
owner_link_fault = recovery.owner_link_fault
PAIRS = {"00:order": "ff:seller", "ff:order": "00:seller"}
ROUNDS = 8


def orders(version):
    return {
        key: {
            "body": "needle",
            "seller": seller,
            "version": version,
            "seller_no": number,
        }
        for number, (key, seller) in enumerate(PAIRS.items(), 1)
    }


def sellers(version):
    return {
        key: {"body": "quartz", "label": key, "generation": version, "number": number}
        for number, key in enumerate(PAIRS.values(), 1)
    }


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the hourly timeline qualification binary",
)
@pytest.mark.parametrize("same_table", [True, False], ids=["self", "distinct"])
def test_hourly_pinned_ranked_join(replicated_cluster, same_table):
    run_join(replicated_cluster, same_table)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the hourly timeline qualification binary",
)
@pytest.mark.parametrize("owner_link_fault", ["join_delivery"], indirect=True)
def test_revoke_during_remote_join(owner_link_fault, request):
    owner_link_fault.heal()
    run_join(request.getfixturevalue("replicated_cluster"), False, owner_link_fault)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the hourly timeline qualification binary",
)
@pytest.mark.parametrize("owner_link_fault", ["join_delivery"], indirect=True)
def test_displaced_join_admission(owner_link_fault, request):
    owner_link_fault.heal()
    cluster = request.getfixturevalue("replicated_cluster")
    run_join(cluster, True, admission_fault=owner_link_fault)


def run_join(cluster, same_table, fault=None, admission_fault=None):
    assert cluster.host == "127.0.0.1"
    left = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", left)
    right = left if same_table else left + "_sellers"
    urls = [f"{url}/tables" for url in cluster.data_api_urls]
    # Neither seller satisfies the left predicate. The decoy does match
    # the ranked term. Do not expose the join key in the final projection.
    initial = orders(0)
    initial["80:decoy"] = {"body": "needle", "seller": "ff:seller", "version": -1}
    # Trap a mistaken right lookup in the left table, even if IDs match.
    initial.update(sellers(0 if same_table else -1))
    seeds = {left: initial}
    if not same_table:
        seeds[right] = sellers(0)
    query = {
        "full_text_search": {"field": "body", "match": "needle"},
        "filter_query": {"doc_id": {"ids": list(PAIRS)}},
        "fields": ["version"],
        "limit": len(PAIRS),
        "profile": True,
        "join": {
            "right_table": right,
            "join_type": "inner",
            "strategy_hint": "index_lookup",
            "on": {"left_field": "seller", "right_field": "_id", "operator": "eq"},
            "right_fields": ["label", "generation"],
        },
    }
    windows = {}
    groups = {}

    with requests.Session() as reads, requests.Session() as writes:
        for session in (reads, writes):
            session.trust_env = False
            session.headers["Connection"] = "close"
        for name, rows in seeds.items():
            backup._create_cluster_table_when_admitted(
                cluster, writes, name, {"num_shards": 3}
            )
            topology = wait_until(
                lambda table=name: cluster.fully_replicated_topology(table),
                timeout_s=90,
                interval_s=0.5,
            )
            assert topology, activation_errors(cluster)
            groups[name] = topology[1]
            backup._batch_cluster_docs_when_writable(
                cluster,
                writes,
                name,
                inserts=rows,
                sync_level="full_index",
                timeout_s=60,
            )
            deadline = time.monotonic() + 90
            probe = {
                "full_text_search": {"field": "body", "match": "quartz"},
                "profile": True,
            }
            while True:
                reply = reads.post(f"{urls[1]}/{name}/query", json=probe, timeout=15)
                if activated_read(reply, len(groups[name])) == "active":
                    break
                assert time.monotonic() < deadline, activation_errors(cluster)
                time.sleep(0.25)

        if fault is not None:
            check_right_revocation(
                cluster, left, right, query, groups[left], fault, groups[right]
            )
            return

        def read(node, floor=None):
            payload = query.copy()
            if floor is not None:
                payload["consistency"] = {
                    "mode": "at_least",
                    "minimum_revision_token": floor[0],
                }
            response = reads.post(
                f"{urls[node]}/{left}/query", json=payload, timeout=60
            )
            assert response.status_code == 200, response.text[:512]
            body = response.json()
            result = body.get("responses", [body])[0]
            assert result["status"] == 200, result
            if same_table:
                assert activated_read(response, len(groups[left])) == "active"
                assert {int(r["group_id"]) for r in result["shard_reads"]} == groups[
                    left
                ]
            hits = result["hits"]["hits"]
            assert len(hits) == len(PAIRS) and {h["_id"] for h in hits} == PAIRS.keys()
            versions = set()
            for hit in hits:
                row = hit["_source"]
                assert row[f"{right}.label"] == PAIRS[hit["_id"]], row
                version = row[f"{right}.generation"]
                assert row["version"] == (version if same_table else 0), row
                versions.add(version)
            assert len(versions) == 1, hits
            observed = versions.pop()
            # Distinct table clocks are independent. Only the right table
            # changes, and both of its rows must belong to one atomic batch.
            if not same_table:
                return observed, None
            instant = int(result["profile"]["statement_read_time"])
            if floor is not None:
                assert instant >= floor[1]
            record_tag_time(windows, observed, instant)
            return observed, (result["revision_token"], instant)

        def replace(version, start):
            rows = sellers(version)
            if same_table:
                rows.update(orders(version))
            start.wait()
            response = writes.post(
                f"{urls[0]}/{right}/batch",
                json={"inserts": rows, "sync_level": "full_index"},
                timeout=60,
            )
            assert response.status_code in (200, 201), response.text[:512]
            result = response.json()
            assert result["status"] == "committed" and result["inserted"] == len(rows)
            assert not result.get("failed") and not result.get("failure"), result

        if admission_fault is None:
            initial_version, floor = read(1)
        else:
            # Admission allocates no lease. Keep the owner's acknowledgement
            # and reject the first admission before any query work is delivered.
            original = admission_fault.observe_response
            admissions = []
            lock = Lock()

            def displace_once(index, body, response):
                original(index, body, response)
                if (
                    body.get("_fault_path", "").endswith("/retained-read")
                    and body.get("operation") == "admit"
                    and response.status_code == 200
                ):
                    with lock:
                        if not admissions:
                            response.status_code = 503
                            response._content = b"TopologyChanged"
                        admissions.append(response.status_code)

            admission_fault.observe_response = displace_once
            try:
                initial_version, floor = read(1)
            finally:
                admission_fault.observe_response = original
                # Keep the fault boundary visible even when the first read
                # fails before it reaches a remote admission.
                with lock:
                    print("join admission statuses", admissions[:8], flush=True)
            assert admissions[:2] == [503, 200], admissions
        assert initial_version == 0
        with ThreadPoolExecutor(max_workers=1) as pool:
            for version in range(1, ROUNDS + 1):
                start = Barrier(2, timeout=15)
                writing = pool.submit(replace, version, start)
                start.wait()
                observed, bound = read(2, floor)
                assert observed in (version - 1, version), observed
                writing.result(timeout=65)
                committed, floor = read(1, bound)
                assert committed == version, (version, committed, windows)

        def check_variant(**changes):
            payload = {**query, "join": {**query["join"], **changes}}
            reply = reads.post(f"{urls[2]}/{left}/query", json=payload, timeout=60)
            assert reply.status_code == 200, reply.text[:512]
            data = reply.json()
            result = data.get("responses", [data])[0]
            assert result["status"] == 200, result
            rows = {h["_id"]: h["_source"] for h in result["hits"]["hits"]}
            assert all("seller" not in row for row in rows.values())
            return rows, result["profile"]["join"]

        # The only eligible seller lives in the opposite key range. Even a
        # left outer shuffle must not replace its missing peer from live data.
        for strategy in ("index_lookup", "shuffle"):
            rows, profile = check_variant(
                strategy_hint=strategy,
                join_type="left",
                right_filters={"filter_prefix": "ff:"},
            )
            assert rows.keys() == PAIRS.keys(), rows
            assert rows["00:order"][f"{right}.generation"] == ROUNDS
            assert f"{right}.label" not in rows["ff:order"]
            if strategy == "shuffle":
                assert profile["strategy_used"] == "shuffle"
                assert profile["worker_attempts"]

        # Revisit the left table through a nested edge. The second join
        # returns a numeric projection without another owner acquisition.
        rows, _ = check_variant(
            right_fields=["label", f"{left}.version"],
            nested_join={
                "right_table": left,
                "join_type": "left",
                "on": {
                    "left_field": "label",
                    "right_field": "seller",
                    "operator": "eq",
                },
                "right_filters": {"filter_query": {"doc_id": {"ids": list(PAIRS)}}},
                "right_fields": ["version"],
            },
        )
        assert rows.keys() == PAIRS.keys()
        for key, row in rows.items():
            assert row[f"{right}.label"] == PAIRS[key]
            assert row[f"{right}.{left}.version"] == (ROUNDS if same_table else 0)

        # Exact primary pages do not need a text index. The numeric key is
        # private to the join even though both input rows are projected.
        primary = {
            **query,
            "join": {
                **query["join"],
                "on": {
                    "left_field": "seller_no",
                    "right_field": "number",
                    "operator": "eq",
                },
            },
        }
        del primary["full_text_search"]
        reply = reads.post(f"{urls[1]}/{left}/query", json=primary, timeout=60)
        assert reply.status_code == 200, reply.text[:512]
        data = reply.json()
        hits = data.get("responses", [data])[0]["hits"]["hits"]
        assert len(hits) == len(PAIRS)
        for hit in hits:
            row = hit["_source"]
            assert row[f"{right}.label"] == PAIRS[hit["_id"]]
            assert "seller_no" not in row and f"{right}.number" not in row

        # Only one order is authorized for the nested edge. An inner edge
        # removes the other seller, even though both matched the outer edge.
        rows, _ = check_variant(
            nested_join={
                "right_table": left,
                "join_type": "inner",
                "on": {
                    "left_field": "label",
                    "right_field": "seller",
                    "operator": "eq",
                },
                "right_filters": {
                    "filter_query": {"term": {"path": "/seller_no", "value": 1}}
                },
                "right_fields": ["version"],
            },
        )
        assert set(rows) == {"00:order"}, rows

        if not same_table:
            check_right_revocation(cluster, left, right, query, groups[left])


def check_right_revocation(
    cluster, left, right, query, left_groups, fault=None, right_groups=()
):
    """Recheck a remote right-table grant even on an existing connection."""
    from urllib.parse import urlsplit

    from conftest import AUTH_BOOTSTRAP_PASSWORD

    leader = urlsplit(cluster.metadata_leader_public_url())
    base = f"{leader.scheme}://{leader.hostname}:{leader.port}"
    account = base + "/auth/v1/users/join_reader"
    endpoint = f"{base}{leader.path}/tables/{left}/query"
    with requests.Session() as admin, requests.Session() as reader:
        admin.trust_env = reader.trust_env = False
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        reader.auth = ("join_reader", os.urandom(16).hex())
        created = admin.post(
            account,
            json={
                "password": reader.auth[1],
                "initial_policies": [
                    {"resource": table, "resource_type": "table", "type": "read"}
                    for table in (left, right)
                ],
            },
            timeout=10,
        )
        assert created.ok, created.status_code

        def read(payload):
            response = reader.post(endpoint, json=payload, timeout=30)
            assert response.status_code == 200, response.text[:256]
            if "join" not in payload:
                assert activated_read(response, len(left_groups)) == "active"
            body = response.json()
            result = body.get("responses", [body])[0]
            assert result["status"] == 200, result
            assert {h["_id"] for h in result["hits"]["hits"]} == PAIRS.keys()
            return result

        before = read(query)
        assert all(f"{right}.label" in h["_source"] for h in before["hits"]["hits"])

        def revoke():
            revoked = admin.delete(
                account + "/permissions",
                params={"resource": right, "resourceType": "table"},
                timeout=10,
            )
            assert revoked.ok, revoked.status_code

        if fault is None:
            revoke()
        else:
            # Hold the owner's successful page reply until the coordinator
            # has acknowledged withdrawal. Never modify the request or page.
            observed, release = Event(), Event()
            original = fault.observe_response
            timed_out = Event()

            def hold_page(index, body, response):
                original(index, body, response)
                path = body.get("_fault_path", "")
                if (
                    path.endswith("/retained-read")
                    and any(f"/groups/{group}/" in path for group in right_groups)
                    and body.get("operation") == "next"
                    and response.status_code == 200
                ):
                    observed.set()
                    if not release.wait(15):
                        timed_out.set()

            fault.observe_response = hold_page
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(reader.post, endpoint, json=query, timeout=30)
                try:
                    assert observed.wait(10), "no successful right-owner page"
                    revoke()
                    assert not pending.done()
                finally:
                    fault.observe_response = original
                    release.set()
                stopped = pending.result(timeout=30)
                assert not timed_out.is_set()
                assert stopped.status_code == 403, stopped.text[:180]
                assert all(value not in stopped.text for value in PAIRS.values())
                assert "hits" not in stopped.text
        denied = reader.post(endpoint, json=query, timeout=30)
        # Join admission intentionally masks an unreadable right table as
        # InvalidQueryRequest. Require the exact public rejection and prove
        # the same request works again when only that grant is restored.
        assert denied.status_code == 400, denied.text[:256]
        assert denied.text.strip() == "invalid query request"
        read({k: v for k, v in query.items() if k != "join"})
        restored = admin.post(
            account + "/permissions",
            json={"resource": right, "resource_type": "table", "type": "read"},
            timeout=10,
        )
        assert restored.ok, restored.status_code
        after = read(query)
        assert after["hits"]["hits"] == before["hits"]["hits"]

        # The same reader can now see both orders and the decoy, but neither
        # seller. Apply the policy before counting, paging or intersecting IDs.
        policy = admin.put(
            account + "/row-filters/" + left,
            json={"term": {"body": "needle"}},
            timeout=10,
        )
        assert policy.ok, policy.status_code
        _check_primary_rows(reader, endpoint, left_groups)


def _check_primary_rows(reader, endpoint, groups):
    # Only the right table changes in the distinct-table fixture. Carry the
    # left count's logical floor into the page without comparing replica clocks.
    page = {"order_by": [{"field": "_id"}], "fields": ["version"], "limit": 2}
    floor, token = 0, None
    for options, total, expected in (
        ({"count": True}, 3, []),
        ({"limit": 0}, 3, []),
        ({**page, "offset": 1}, 3, [("80:decoy", -1), ("ff:order", 0)]),
        (
            {
                **page,
                "filter_query": {"doc_id": {"ids": ["00:seller", "ff:order"]}},
            },
            1,
            [("ff:order", 0)],
        ),
    ):
        payload = {"profile": True, **options}
        mode = "published" if token is None else "at_least"
        if token is not None:
            payload["consistency"] = {"mode": mode, "minimum_revision_token": token}
        reply = reader.post(endpoint, json=payload, timeout=30)
        assert reply.status_code == 200, reply.text[:256]
        result, issue = hourly_query_result(reply.json())
        assert issue is None and result["status"] == 200, (issue, result)
        floor = statement_read_time(result, len(groups), mode, minimum=floor)
        assert {item["group_id"] for item in result["shard_reads"]} == groups
        token = result["revision_token"]
        assert exact_hourly_total(result, total), result
        hits = result["hits"].get("hits", [])
        assert [(hit["_id"], hit["_source"]) for hit in hits] == [
            (key, {"version": version}) for key, version in expected
        ]
