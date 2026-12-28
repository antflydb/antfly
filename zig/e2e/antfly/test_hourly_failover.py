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

"""Run the activated histogram through a real Raft owner replacement."""

import os
import re
import time
from collections import Counter
from types import SimpleNamespace

import pytest
import requests
import test_backup_restore as backup
from test_hourly_statement import activated_read, fresh_roster, histogram_errors

replicated_cluster = backup.three_by_three_backup_cluster


def activation_errors(cluster):
    # A pending activation and a completed activation with unavailable
    # readers need different investigations. Keep only error classes.
    counts = Counter()
    for path in cluster.metadata_log_paths + cluster.data_log_paths:
        try:
            with path.open("rb") as stream:
                stream.seek(max(0, path.stat().st_size - 65536))
                tail = stream.read(65536)
        except OSError:
            continue
        for line in tail.splitlines():
            failure = re.search(rb"statement_failure phase=(\w+) cause=(\w+)", line)
            if failure:
                counts[
                    ("statement", *[x.decode("ascii") for x in failure.groups()])
                ] += 1
            destination = re.search(
                rb"statement destination (\w+)((?: \w+=(?:true|false|[0-9]+))+)",
                line,
            )
            if destination:
                counts[
                    (
                        "destination",
                        destination[1].decode(),
                        destination[2].decode(),
                    )
                ] += 1
            rejection = re.search(
                rb"retained read rejected operation=(\w+) status=(\d+) catalog_ack=(true|false) reason=(\w+)",
                line,
            )
            if rejection:
                counts[
                    ("retained", *[x.decode("ascii") for x in rejection.groups()])
                ] += 1
            for stage, marker in (
                ("activation", b"statement activation deferred"),
                ("read", b"public table query read failed"),
                ("execution", b"public table query execution failed"),
            ):
                if marker in line:
                    match = re.search(rb"\berr=(?:error\.)?([A-Za-z0-9_]+)", line)
                    if match:
                        counts[(stage, match[1].decode("ascii"))] += 1
    return counts.most_common(12)


def test_activation_diagnostics_distinguish_stale_route_from_activation(tmp_path):
    path = tmp_path / "voter.log"
    path.write_bytes(
        b"statement activation deferred err=InvalidTimelineOwner\n"
        b"statement_failure phase=span cause=StorageReadTemporarilyUnavailable table=private\n"
    )
    cluster = SimpleNamespace(metadata_log_paths=[], data_log_paths=[path])
    assert dict(activation_errors(cluster)) == {
        ("activation", "InvalidTimelineOwner"): 1,
        ("statement", "span", "StorageReadTemporarilyUnavailable"): 1,
    }


def hourly_fixture(name):
    field = {"type": "string", "x-antfly-field": {"type": "date", "sortable": True}}
    config = {
        "num_shards": 3,
        "schema": {
            "default_type": "trip",
            "document_schemas": {
                "trip": {"schema": {"type": "object", "properties": {"at": field}}}
            },
        },
        "indexes": {
            "counts": {
                "type": "algebraic",
                "derive_from_schema": True,
                "aggregates": [
                    {"name": "h", "op": "count", "time": "at", "bucket": "hour"}
                ],
            }
        },
    }
    table = f"/tables/{name}"
    query = {
        "limit": 0,
        "count": True,
        "profile": True,
        "aggregations": {
            "h": {
                "type": "date_histogram",
                "field": "at",
                "calendar_interval": "hour",
                "min_doc_count": 1,
            }
        },
        "query": {
            "bool": {
                "filter": [
                    {
                        "field": "at",
                        "start": "2026-12-01T00:00:00Z",
                        "end": "2026-12-02T00:00:00Z",
                        "inclusive_start": True,
                        "inclusive_end": False,
                    }
                ]
            }
        },
    }
    return config, table, query


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the opt-in timeline qualification binary",
)
def test_hourly_owner_replacement(replicated_cluster):
    """Keep the default-to-default control independent of the recovery build."""
    _owner_replacement(replicated_cluster)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
def test_hourly_recover_owner_replacement(replicated_cluster):
    """Rollback must serve existing timelines without reserving new ones."""
    recover = os.environ.get("ANTFLY_HOURLY_RECOVER_BIN")
    assert recover and os.path.isabs(recover), "set ANTFLY_HOURLY_RECOVER_BIN"
    assert os.path.isfile(recover) and os.access(recover, os.X_OK)
    for prefix in (
        replicated_cluster.data_command_prefix,
        replicated_cluster.metadata_command_prefix,
    ):
        assert not os.path.samefile(recover, prefix[0]), (
            "expected a separate recover build"
        )
    _owner_replacement(replicated_cluster, recover=recover)


def _statement_ready(session, url, name, table_id):
    # The public table projection only sets statement_ready for marked tables.
    observed = session.get(url, timeout=10)
    assert observed.status_code == 200, observed.status_code
    table = observed.json()
    assert table["name"] == name and int(table["table_id"]) == table_id
    return table.get("statement_ready")


def _owner_replacement(cluster, *, recover=None):
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    config, table, query = hourly_fixture(name)
    with requests.Session() as s:
        s.headers["Connection"] = "close"

        def create(table_name):
            backup._create_cluster_table_when_admitted(cluster, s, table_name, config)
            deadline = time.monotonic() + 90
            while not (topology := cluster.fully_replicated_topology(table_name)):
                assert time.monotonic() < deadline, "replication did not converge"
                time.sleep(0.5)
            return topology

        table_id, groups = create(name)
        print("hourly replicated", flush=True)
        urls = [u + table for u in cluster.data_api_urls]
        activation_started = time.monotonic()
        response = s.post(urls[0] + "/query", json=query, timeout=10)
        assert fresh_roster(response, len(groups)) == groups
        print(
            f"hourly activated elapsed_s={time.monotonic() - activation_started:.3f}",
            flush=True,
        )
        keys = ["a", "m", "z", "愛", "\x07", "ѐ"]

        def write(node, hour):
            docs = {key: {"at": hour} for key in keys}
            reply = s.post(
                urls[node] + "/batch",
                json={"inserts": docs, "sync_level": "full_index"},
                timeout=60,
            )
            assert reply.status_code == 201, (reply.status_code, reply.text[:256])
            batch = reply.json()
            assert batch["status"] == "committed" and batch["inserted"] == len(docs), (
                batch
            )

        issued = {}

        def verify(node, hour, floor=None):
            payload = dict(query)
            if floor:
                payload["consistency"] = {
                    "mode": "at_least",
                    "minimum_revision_token": floor,
                }
            r = s.post(urls[node] + "/query", json=payload, timeout=30)
            mode = "at_least" if floor else "published"
            assert fresh_roster(r, len(groups), mode=mode) == groups
            body = r.json()
            result = body.get("responses", [body])[0]
            instant = int(result["profile"]["statement_read_time"])
            token = result["revision_token"]
            if floor:
                assert instant >= issued[floor]
            assert issued.setdefault(token, instant) == instant
            assert not list(
                histogram_errors(
                    "h", result["aggregations"]["h"]["buckets"], {hour: len(keys)}
                )
            )
            return token

        # Reuse the victim's Raft directory. A recovery-only replacement
        # must serve the timeline installed by the fresh CREATE build.
        if recover:
            cluster.data_command_prefix = (recover, "data")
            cluster.metadata_command_prefix = (recover, "metadata")

        first = "2026-12-01T08:00:00Z"
        second = "2026-12-01T09:00:00Z"
        write(0, first)
        floor = verify(1, first)
        group = min(groups)
        old = int(cluster.wait_for_group_leader(group)["leader_store_id"])
        assert old in (4, 5, 6)
        victim = old - 4
        proc = cluster.data_procs[victim]
        proc.kill()
        proc.wait(timeout=10)
        try:
            until = time.monotonic() + 60
            while True:
                leader = cluster.metadata_leader_id_once(request_timeout_s=1)
                if leader:
                    snap = cluster.metadata_snapshot(leader - 1)
                    # The failed store can lead multiple ranges. Wait for
                    # election on each, without retrying any query or write.
                    elected = {
                        int(row["group_id"])
                        for row in snap["merged_group_statuses"]
                        if row["leader_known"]
                        and int(row["leader_store_id"]) in {4, 5, 6} - {old}
                    }
                    if groups <= elected:
                        break
                assert time.monotonic() < until, "no replacement leader"
                time.sleep(0.25)
            survivor = verify((victim + 1) % 3, first, floor)
            write((victim + 1) % 3, second)
            updated = verify((victim + 2) % 3, second, survivor)
            assert issued[updated] > issued[survivor]
        finally:
            cluster.restart_crashed_node(metadata=False, index=victim)
        reopened = verify(victim, second, updated)

        # Replace the catalog authority too. The replacement must serve
        # the same timeline without recording another activation or
        # consulting the old coordinator for a witnessed combination.
        metadata_id = cluster.metadata_leader_id(timeout_s=30)
        assert metadata_id in (1, 2, 3)
        coordinator = cluster.metadata_procs[metadata_id - 1]
        coordinator.kill()
        coordinator.wait(timeout=10)
        try:
            successor = cluster.metadata_leader_id(timeout_s=60)
            assert successor in {1, 2, 3} - {metadata_id}
            after_election = verify((victim + 1) % 3, second, reopened)
            third = "2026-12-01T10:00:00Z"
            write((victim + 2) % 3, third)
            newest = verify(victim, third, after_election)
            assert issued[newest] > issued[after_election]
        finally:
            cluster.restart_crashed_node(metadata=True, index=metadata_id - 1)
        verify((victim + 2) % 3, third, newest)
        if recover:
            # Reopening a follower alone does not exercise metadata leadership.
            # Reopen every voter on its original disk so any election, including
            # during CREATE, can only choose a recovery-only leader.
            cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))
            assert cluster.metadata_leader_id(timeout_s=60) in (1, 2, 3)
            assert all(recover in proc.args for proc in cluster.metadata_procs)
            assert recover in cluster.data_procs[victim].args

            # Compare identical definitions on the same API process. A copied
            # fresh binary also serves the old table, but would mark the new one.
            control = name + "_recover"
            control_url = f"{cluster.data_api_urls[victim]}/tables/{control}"
            control_id, control_groups = create(control)
            assert control_id != table_id
            assert _statement_ready(s, urls[victim], name, table_id) is True
            assert _statement_ready(s, control_url, control, control_id) is None
            probe = s.post(control_url + "/query", json=query, timeout=30)
            state = activated_read(probe, len(control_groups), mode="published")
            assert state == "legacy", state

            fourth = "2026-12-01T11:00:00Z"
            write(victim, fourth)
            final = verify(victim, fourth, newest)
            assert issued[final] > issued[newest]
            for index in range(3):
                verify(index, fourth, final)
            print("hourly recovery-only replacements served and advanced the floor")


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the opt-in timeline qualification binary",
)
def test_hourly_restore_forks_timeline(replicated_cluster):
    cluster = replicated_cluster
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    config, table, query = hourly_fixture(name)
    first = "2026-12-01T03:00:00Z"
    second = "2026-12-01T04:00:00Z"
    source = {}
    urls = [url + table for url in cluster.data_api_urls]

    def read(session, node, hour, *, restoring=False, minimum=None):
        body = dict(query)
        if minimum:
            body["consistency"] = {
                "mode": "at_least",
                "minimum_revision_token": minimum,
            }
        deadline = time.monotonic() + 90
        while True:
            reply = session.post(urls[node] + "/query", json=body, timeout=30)
            mode = "at_least" if minimum else "published"
            state = activated_read(reply, 3, mode=mode)
            if state == "active":
                break
            assert (
                restoring
                and state in ("http_503", "query_503")
                and time.monotonic() < deadline
            ), (state, activation_errors(cluster))
            time.sleep(0.25)
        data = reply.json()
        row = data.get("responses", [data])[0]
        token = row["revision_token"]
        if hour:
            assert not list(
                histogram_errors("h", row["aggregations"]["h"]["buckets"], {hour: 3})
            )
        return token

    def write(session, node, docs):
        reply = session.post(
            urls[node] + "/batch",
            json={"inserts": docs, "sync_level": "full_index"},
            timeout=60,
        )
        assert reply.status_code in (200, 201), reply.text[:256]
        result = reply.json()
        assert result["status"] == "committed" and result["inserted"] == 3
        return result

    def seed(cluster, session, table_name, docs):
        assert table_name == name
        read(session, 0, None)
        for doc in docs.values():
            doc["at"] = first
        source["docs"] = docs
        result = write(session, 0, docs)
        source["token"] = read(session, 1, first)
        return result

    backup._three_by_three_cluster_backup_restore(
        cluster, table_name=name, table_config=config, seed=seed
    )
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        fresh = read(session, 2, first, restoring=True)
        assert fresh != source["token"]
        # Even a byte-identical restore under the same public name is a new
        # history. The old lower bound cannot authorize any rows or buckets.
        stale = session.post(
            urls[1] + "/query",
            json=dict(
                query,
                consistency={
                    "mode": "at_least",
                    "minimum_revision_token": source["token"],
                },
            ),
            timeout=30,
        )
        assert_foreign_timeline_rejected(stale)
        write(session, 1, {k: dict(v, at=second) for k, v in source["docs"].items()})
        for node in range(3):
            read(session, node, second, minimum=fresh)


def assert_foreign_timeline_rejected(response):
    # Request validation may reject a foreign timeline before dispatch.
    if response.status_code == 400 and response.text.strip() == "invalid query request":
        return
    payload = response.json()
    row = payload.get("responses", [payload])[0]
    assert row.get("status", response.status_code) in (400, 409, 422), response.text[
        :256
    ]
    assert not row.get("aggregations") and not row.get("hits")


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires an isolated fresh timeline build",
)
def test_hourly_catalog_activation(replicated_cluster):
    """CREATE activates every eligible table regardless of its name or catalog order."""
    cluster = replicated_cluster
    assert cluster.host == "127.0.0.1"
    with requests.Session() as session:
        session.headers["Connection"] = "close"

        def create(name):
            config, path, query = hourly_fixture(name)
            config["num_shards"] = 2
            backup._create_cluster_table_when_admitted(cluster, session, name, config)
            deadline = time.monotonic() + 90
            while not (
                topology := cluster.fully_replicated_topology(name, shard_count=2)
            ):
                assert time.monotonic() < deadline, name
                time.sleep(0.5)
            _, groups = topology
            return cluster.data_api_urls[0] + path + "/query", query, groups

        def read(table):
            url, query, groups = table
            response = session.post(url, json=query, timeout=15)
            assert fresh_roster(response, len(groups)) == groups
            payload = response.json()
            return payload.get("responses", [payload])[0]["revision_token"]

        control = create("control_hourly")
        control_token = read(control)
        last = create("hourly_zeta")
        first_token = read(last)
        earlier = create("hourly_alpha")
        assert len({control_token, first_token, read(earlier)}) == 3
        url, query, _ = earlier
        wrong = dict(
            query,
            consistency={"mode": "at_least", "minimum_revision_token": first_token},
        )
        assert_foreign_timeline_rejected(session.post(url, json=wrong, timeout=15))
        # Sibling CREATE and a rejected token must leave all tables readable.
        for table in (last, earlier, control):
            read(table)
