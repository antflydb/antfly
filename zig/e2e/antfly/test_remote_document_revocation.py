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

"""Gateways recheck read grants across remote dispatch and voter changes."""

import base64
import json
import os
import threading
from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
import retained_statement_qualification as statements
from conftest import AUTH_BOOTSTRAP_PASSWORD, DEFAULT_ANTFLY_BIN, resolve_binary_path
from helpers import wait_until
from test_auth import AuthApi
from test_backup_restore import (
    ThreeByThreeBackupCluster,
    _assert_local_rows_at,
    _check_vector_probes,
    _create_cluster_table_when_admitted,
    _create_external_index,
    _create_graph_index,
    _encrypted_frozen_cluster,
    _placement_rosters,
    _quepaxa_session_keys,
    _seed_cluster_docs_when_writable,
)
from test_context_sources_auth import (
    _as,
    _assert_query_withheld,
    _create_user,
    _record_revocation,
)
from test_managed_raft_upgrade import record_traffic


# Only fixed owner error names may be included in the SQL diagnostic. A
# failed capture can also carry an arbitrary peer response.
_CAPTURE_FAILURES = frozenset(
    b"ReadUnavailable StorageReadTemporarilyUnavailable SqlStatementReadUnavailable "
    b"RetainedReadNotFound RetainedReadExpired RetainedReadScopeChanged "
    b"TopologyChanged NotLeader UnknownGroup GroupLeaderUnavailable "
    b"Backpressured DeadlineExceeded Canceled Forbidden".split()
)
_SQL_OPERATIONS = frozenset(
    "admit capture validate snapshot open open_snapshot open_frozen next close cancel".split()
)


def _retained_row_ids(body):
    """Read the ordered row identities before the ARP2 column blocks."""
    # api/retained_read_page.zig writes a dictionary, cursor and row headers
    # ahead of its typed columns. A control response is never an empty page.
    offset = 0

    def take(size):
        nonlocal offset
        end = offset + size
        assert end <= len(body)
        part = body[offset:end]
        offset = end
        return part

    def number():
        return int.from_bytes(take(4), "little")

    def optional_blob():
        size = number()
        if size != 0xFFFFFFFF:
            take(size)

    assert take(4) == b"ARP\x02"
    take(8)  # sequence
    count, columns = number(), number()
    for _ in range(columns):
        take(number())
    optional_blob()  # continuation key
    ids = []
    for _ in range(count):
        ids.append(take(number()).decode("utf-8"))
        take(12)  # row version and schema version
        digest = take(1)[0]
        assert digest in (0, 1, 2, 3)
        if digest in (1, 2):
            take(32)
        if digest == 2:
            take(8)
        optional_blob()  # document
        take(columns)  # column presence
    return ids


class _RemoteReads:
    """Change the gateway's own grant once an owner request is on the wire."""

    def __init__(self):
        self.lock = threading.Lock()
        self.pending = None
        self.traffic = {}
        # The recording proxy handles both halves of a single HTTP exchange
        # on the same thread. Classify a retained reply by its request.
        self.exchange = threading.local()
        self.observed = set()
        self.capture_failure = None

    def observe(self, index, path, body, *, reply_status=None):
        if reply_status is None:
            self.exchange.operation = (
                json.loads(body)["operation"]
                if path.endswith("/retained-read")
                else None
            )
        with self.lock:
            if self.pending is None:
                return False
            match, change, done, expected_reply = self.pending
            if self.exchange.operation is not None:
                self.observed.add((self.exchange.operation, reply_status or 0))
                if self.exchange.operation == "capture" and (reply_status or 0) >= 400:
                    self.capture_failure = (
                        body.decode("ascii")
                        if isinstance(body, bytes)
                        and len(body) <= 64
                        and body in _CAPTURE_FAILURES
                        else "unknown"
                    )
            if reply_status != expected_reply or not match(path, body):
                return False
            self.pending = None
        try:
            change()
        except Exception as exc:
            done.set_exception(exc)
        else:
            done.set_result((index, path))
        # Forward the original request or the already completed owner page.
        return False

    def observe_during(self, match, change, read, *, reply_status=None):
        done = Future()
        with self.lock:
            self.observed.clear()
            self.capture_failure = None
            self.pending = (match, change, done, reply_status)
        try:
            response = read()
        finally:
            with self.lock:
                self.pending = None
        return response, done

    def _sql_failure(self, mode, phase, response):
        failure = statements._StatementFailure(mode, phase, response)
        observed = {
            (op if op in _SQL_OPERATIONS else "other", status)
            for op, status in self.observed
        }
        failure.add_note(
            f"Owner capture={self.capture_failure}, observed={sorted(observed)[:12]}"
        )
        return failure

    def initial(self, case, fetch):
        response, _ = self.observe_during(lambda *_: False, lambda: None, fetch)
        if response.status_code != 200:
            failure = self._sql_failure(case.mode, "capture", response)
            # Only a recognized initial refusal before *any* owner dispatch
            # may be polled again. In particular, never replay a canceled cut.
            if not self.observed and failure.retry_capture:
                return None
            raise failure
        return statements.allowed(case, response)

    def during(
        self,
        match,
        change,
        read,
        owner_status,
        owner_method,
        *,
        at_reply=False,
        fresh_mode=None,
    ):
        starts = {index: len(log) for index, log in self.traffic.items()}
        response, done = self.observe_during(
            match, change, read, reply_status=owner_status if at_reply else None
        )
        if fresh_mode and not done.done():
            raise self._sql_failure(fresh_mode, "fresh", response)
        assert done.done(), (
            "no intercepted owner read",
            response.status_code,
            sorted(self.observed),
        )
        index, path = done.result()
        # Prove an owner actually completed the lookup or page. A proxy
        # rejection or an unrelated failed RPC is not revocation evidence.
        assert any(
            method == owner_method and route == path and status == owner_status
            for method, route, status, _ in self.traffic[index][starts[index] :]
        ), (owner_method, path, owner_status)
        return response


def _fresh_after_overwrite(
    cluster, topology, owners, target, updated, reads, match, fetch
):
    # A committed write and an earlier retained reply do not prove every
    # possible reader has applied the replacement. Wait on direct replica
    # lookups before issuing exactly one new SQL statement via the gateway.
    (group,) = topology[1]
    assert len(owners) == 3 and owners <= set(cluster.data_node_ids)
    _assert_local_rows_at(
        cluster,
        cluster.last_metadata_snapshots[0],
        cluster.data_urls,
        topology,
        {target: updated.rows[target]},
        rosters={group: owners},
        consistency="read_index",
        timeout_s=5,
    )
    return reads.during(
        match, lambda: None, fetch, 200, "POST", at_reply=True, fresh_mode=updated.mode
    )


@pytest.fixture(params=("raft", "quepaxa"))
def remote_document_cluster(request, monkeypatch, tmp_path):
    backend = request.param
    if backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1":
        pytest.skip("set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or Path(binary).name != "antfly":
        pytest.skip("requires the packaged antfly CLI")

    reads = _RemoteReads()

    class Cluster(ThreeByThreeBackupCluster):
        auth_enabled = True

        def _data_command(self, index):
            proxy, reads.traffic[index] = record_traffic(
                cleanup,
                self.data_ports[index],
                None,
                deny=lambda path, body: reads.observe(index, path, body),
                before_reply=lambda path, status, body: reads.observe(
                    index, path, body, reply_status=status
                ),
            )
            return [*super()._data_command(index), "--api-advertise-url", proxy]

    with ExitStack() as cleanup:
        if backend == "quepaxa":
            _quepaxa_session_keys(monkeypatch, tmp_path)
            cluster = Cluster(
                binary,
                backend=backend,
                root_parent=tmp_path,
                data_voters=4,
                protect_quepaxa_replica=True,
            )
        else:
            cluster, _ = _encrypted_frozen_cluster(
                binary, monkeypatch, tmp_path, data_voters=4, cluster_type=Cluster
            )
        cleanup.callback(cluster.stop)
        yield cluster, reads


def _check_remote_statement(cluster, reads, request, case):
    # Resolve placement per table. A second table need not use the same
    # three owners as the earlier document and graph checks.
    with requests.Session() as seed:
        seed.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            cluster, seed, case.table, statements.definition(case)
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(
                case.table, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        )
        assert topology, case.mode
        _, groups = topology
        (group,) = groups
        owners = _placement_rosters(cluster.last_metadata_snapshots[0], groups)[group]
        (gateway,) = set(cluster.data_node_ids) - owners
        gateway_url = cluster.data_api_urls[cluster.data_node_ids.index(gateway)]
        _seed_cluster_docs_when_writable(
            cluster, seed, case.table, case.rows, sync_level="full_index"
        )

    api = AuthApi(gateway_url, cluster)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    reader = f"sql_{case.mode}"
    _create_user(api, reader, [(case.table, "read")])
    permissions = f"/auth/v1/users/{reader}/permissions"
    keys = f"/auth/v1/users/{reader}/api-keys"
    key = api.post(keys, {"name": "retained"})
    control = api.post(keys, {"name": "control"})
    prefix = f"/internal/v1/groups/{group}/tables/"

    def first_page(path, _body):
        # The participant URL contains the routed storage name. Select the
        # first next RPC on this table's sole group, then check the exact
        # three row identities on the fresh and intercepted reply pages.
        return (
            path.startswith(prefix)
            and path.endswith("/retained-read")
            and reads.exchange.operation == "next"
        )

    def owner_page(path, body):
        return first_page(path, body) and sorted(_retained_row_ids(body)) == sorted(
            case.rows
        )

    def fetch():
        return statements.fetch(api, case, key)

    def regrant():
        statements.withdraw(api, permissions, case)
        api.post(permissions, statements.grant(case))

    def withdraw():
        api.delete(f"{keys}/{key['key_id']}")

    def intercept(change):
        result = reads.during(owner_page, change, fetch, 200, "POST", at_reply=True)
        return statements.denied(case, result, 403)

    if cluster.data_backend == "raft":
        # The write may have finished on a newly elected owner. Recheck the
        # independent reports before sending even the first SQL capture.
        # Once a request reaches an owner, no failed cut may be replayed.
        def ready():
            current = cluster.fully_replicated_topology(
                case.table, shard_count=1, replica_count=len(owners)
            )
            if current != topology:
                return None
            for view in cluster.last_metadata_snapshots:
                if _placement_rosters(view, groups)[group] != owners:
                    return None
            return statements.raft_reader_authority(
                cluster.last_metadata_snapshots, group, owners
            )

        authority = wait_until(ready, timeout_s=30)
        assert authority, f"{case.mode} has no agreed Raft statement owner"
    initial = wait_until(lambda: reads.initial(case, fetch), timeout_s=30)
    assert initial is not None, case.mode
    # Hold the first page request after the owner issued a cursor but
    # before it reads any rows. Overwrite an existing key while the same
    # bearer remains authorized. A fresh statement must see the new value.
    target = next(iter(case.rows))
    updated = replace(case, rows=case.rows | {target: case.later})
    writes = []

    def overwrite():
        response = api.request_raw(
            "POST",
            f"/tables/{case.table}/batch",
            json={"inserts": {target: case.later}, "sync_level": "full_index"},
            allow_redirects=False,
            timeout=10,
        )
        assert response.status_code in (200, 201), response.status_code
        receipt = response.json()
        assert receipt["status"] == "committed" and receipt["inserted"] == 1
        assert not receipt.get("failure") and not receipt.get("failed")
        writes.append(response)

    with statements.revocable_statement(
        api, permissions, case, updated, key, logs=cluster.data_log_paths
    ):
        held = reads.during(first_page, overwrite, fetch, 200, "POST")
        statements.allowed(case, held)
        assert case.later["body"] not in held.text
        fresh = _fresh_after_overwrite(
            cluster, topology, owners, target, updated, reads, owner_page, fetch
        )
        statements.allowed(updated, fresh)
        assert case.rows[target]["body"] not in fresh.text

    replaced = intercept(regrant)
    restored = statements.allowed(updated, fetch())
    revoked = intercept(withdraw)
    retry, dispatched = reads.observe_during(
        lambda path, _: path.startswith(prefix) and path.endswith("/retained-read"),
        lambda: None,
        fetch,
    )
    statements.denied(case, retry, 401)
    assert not dispatched.done(), case.mode
    current = statements.allowed(updated, statements.fetch(api, case, control))
    (write,) = writes
    _record_revocation(
        request, f"remote-sql-same-key-{case.mode}", initial, write, held, fresh
    )
    _record_revocation(
        request,
        f"remote-sql-{case.mode}",
        initial,
        replaced,
        restored,
        revoked,
        retry,
        current,
    )


@pytest.mark.e2e_resource("antfly_process")
def test_remote_document_grant_revocation(
    remote_document_cluster, record_property, request
):
    cluster, reads = remote_document_cluster
    table = "remote_grants"
    orders = "remote_orders"
    visible = {"title": "protected gold marker", "tier": "gold"}
    hidden = {"title": "protected silver marker", "tier": "silver"}
    vectors = {"doc-a": [1.0, 0.0, 0.0], "doc-b": [0.0, 1.0, 0.0]}
    with requests.Session() as seed:
        seed.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, seed, orders, {"num_shards": 1})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(
                orders, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        )
        _create_graph_index(seed, cluster.data_api_urls[0], orders)
        _create_cluster_table_when_admitted(cluster, seed, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        table_id, groups = topology
        (group,) = groups
        snapshot = cluster.last_metadata_snapshots[0]
        (physical,) = [
            item["name"] for item in snapshot["tables"] if item["table_id"] == table_id
        ]
        owners = _placement_rosters(snapshot, groups)[group]
        (gateway,) = set(cluster.data_node_ids) - owners
        gateway_url = cluster.data_api_urls[cluster.data_node_ids.index(gateway)]
        _create_external_index(cluster, seed, table, "dense", {"dimension": 3})
        _seed_cluster_docs_when_writable(
            cluster,
            seed,
            table,
            {
                key: {**row, "_embeddings": {"dense": vectors[key]}}
                for key, row in (("doc-a", visible), ("doc-b", hidden))
            },
            sync_level="full_index",
        )
        # The gateway may own the source, but never the foreign documents.
        # Keep both targets on one owner page and publish the graph and text
        # projections before the first reader request.
        edges = [
            {"target": key, "metadata": {"target_table": table}}
            for key in ("doc-a", "doc-b")
        ]
        _seed_cluster_docs_when_writable(
            cluster,
            seed,
            orders,
            {
                "order-a": {
                    "customer_tier": "gold",
                    "body": "shipment",
                    "_edges": {"links": {"cites": edges}},
                },
                "order-b": {"customer_tier": "silver", "body": "shipment"},
            },
            sync_level="full_index",
        )
        # Observe both postings through this gateway before installing grant
        # changes. No retries are allowed around the release checks below.
        _check_vector_probes(
            cluster,
            seed,
            table,
            [("dense", vector, key) for key, vector in vectors.items()],
            apis=[gateway_url],
        )

    # Basic accounts and their derived keys are scoped to the serving listener.
    api = AuthApi(gateway_url, cluster)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    reader = "remote_reader"
    _create_user(api, reader, [(table, "read"), (orders, "read")])
    policy = f"/auth/v1/users/{reader}/row-filters/{table}"
    keys = f"/auth/v1/users/{reader}/api-keys"
    api.put(policy, {"term": {"tier": "gold"}})
    prefix = f"/internal/v1/groups/{group}/tables/"
    retained_path = f"{prefix}{quote(physical, safe='')}/retained-read"
    documents = f"{api.url}/tables/{table}/documents"
    # A shuffle profile by itself doesn't establish that a second process
    # served the right input. Use a non-key equality to force a broadcast
    # and wait for the right table's pinned page on its actual owner.
    joined = {
        "full_text_search": {"field": "body", "match": "shipment"},
        "fields": ["body"],
        "profile": True,
        "limit": 5,
        "join": {
            "right_table": table,
            "join_type": "inner",
            "strategy_hint": "broadcast",
            "on": {
                "left_field": "customer_tier",
                "right_field": "tier",
                "operator": "eq",
            },
            "right_fields": ["title", "tier"],
        },
    }

    ranked_query = {
        "full_text_search": {"field": "title", "match": "marker"},
        "fields": ["tier", "title"],
        "highlight": {"fields": ["title"]},
        "aggregations": {"tiers": {"type": "terms", "field": "tier"}},
        "profile": True,
        "limit": 5,
    }

    # The second key wins by vector distance. A gold-only grant must
    # replace that winner before the one-result limit is applied.
    embedding_query = {
        "embeddings": {"dense": [0.25, 1.0, 0.0]},
        "indexes": ["dense"],
        "fields": ["title", "_embeddings.dense"],
        "limit": 1,
    }

    def projected_winner(page, owner_rows):
        key = "doc-b" if "doc-b" in owner_rows else "doc-a"
        hits = page["hits"]["hits"]
        return (
            len(hits) == 1
            and hits[0]["_id"] == key
            and hits[0].get("_source")
            == {
                "title": owner_rows[key]["title"],
                "_embeddings": {"dense": vectors[key]},
            }
        )

    graph_query = {
        "fields": ["body"],
        "graph_queries": {
            "walk": {
                "index": "links",
                "traverse": {
                    "start": {"keys": ["order-a"]},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                    "include_documents": True,
                    "fields": ["title"],
                },
            }
        },
    }

    def check(surface, *, key=None, expected=200, filtered=True):
        # Short unfiltered keys still take the GET transport during upgrades.
        # A credential alone must fence both the body and the absence result.
        owner_method = "GET" if key is not None and not filtered else "POST"
        projected = surface == "join_left_reply"
        joining = projected or surface in ("join_source", "join_unfiltered")
        ranked = surface in ("ranked_reply", "ranked_reply_unfiltered")
        graph = surface == "graph_reply"
        embedding = surface == "embedding_reply"
        at_reply = ranked or projected or graph or embedding
        join_query = joined
        if projected:
            # Both join keys are execution inputs only. Even when row policy
            # excludes every right match, the left sources remain visible.
            join_query = {
                **joined,
                "join": {
                    **joined["join"],
                    "join_type": "left",
                    "right_fields": ["title"],
                },
            }
        sources = {"doc-a": visible}
        if not filtered:
            sources["doc-b"] = hidden
        start, end = ("none-", "none.") if surface == "empty" else ("doc-", "doc.")
        token = api.post(keys, {"name": f"remote-{surface}"})

        def replace_filter():
            if projected:
                api.put(policy, {"term": {"tier": "bronze"}})
                return
            api.put(policy, {"term": {"tier": "silver"}})
            if filtered:
                api.put(policy, {"term": {"tier": "gold"}})
            else:
                api.delete(policy)

        def match(
            path, body, *, key=key, owner_method=owner_method, owner_rows=sources
        ):
            if not path.startswith(prefix):
                return False
            retained = path == retained_path
            search = retained and reads.exchange.operation == "ranked_search"
            if embedding:
                # The compact worker and full query routes both return hits.
                # A candidate ID without its projected vector is insufficient.
                if not search and not path.endswith(("/query", "/vector-worker")):
                    return False
                return projected_winner(json.loads(body)["responses"][0], owner_rows)
            if graph:
                # Existence probes also return successful hits. Hold only
                # the completed foreign document batch, before projection
                # is released to the reader.
                if not path.endswith("/graph-hydrate"):
                    return False
                hits = json.loads(body)["hits"]
                if len(hits) != len(owner_rows):
                    return False
                observed = {
                    h["id"]: json.loads(h["stored_data"]).get("title")
                    for h in hits
                    if h.get("stored_data")
                }
                return observed == {k: row["title"] for k, row in owner_rows.items()}
            if at_reply:
                # Hold the completed owner result, including an empty right
                # projection. A dispatch alone cannot prove late revocation.
                if projected and retained and reads.exchange.operation == "next":
                    return sorted(_retained_row_ids(body)) == sorted(owner_rows)
                if not (search or path.endswith("/query")):
                    return False
                # An HTTP 200 can contain a failed subquery. Intercept only
                # a completed published result for the authorized documents.
                (page,) = json.loads(body)["responses"]
                return (
                    page.get("status") == 200
                    and page.get("consistency", {}).get("mode") == "published"
                    and sorted(h["_id"] for h in page["hits"]["hits"])
                    == sorted(owner_rows)
                )
            if joining:
                return bool(body) and (
                    path.endswith("/query")
                    or (retained and reads.exchange.operation == "next")
                )
            if key is None:
                if not path.endswith("/documents"):
                    return False
                payload = json.loads(body)
                return (
                    payload.get("from") == start
                    and bool(payload.get("filter_query")) == filtered
                )
            if owner_method == "GET":
                return not body and path.partition("?")[0].endswith(f"/documents/{key}")
            if not path.endswith("/document-read"):
                return False
            payload = json.loads(body)
            return (
                payload["operation"] == "lookup"
                and bool(payload.get("credential_filter_json"))
                and payload["key_base64"]
                == base64.urlsafe_b64encode(key.encode()).decode().rstrip("=")
            )

        def fetch(*, as_owner=False, key=key):
            creds = (
                {"auth": (reader, reader)}
                if as_owner
                else {"headers": {"Authorization": f"Bearer {token['encoded']}"}}
            )
            if joining or ranked or graph or embedding:
                target, query = table, embedding_query if embedding else ranked_query
                if joining:
                    target, query = orders, join_query
                elif graph:
                    target, query = orders, graph_query
                return requests.post(
                    f"{api.url}/tables/{target}/query", json=query, timeout=30, **creds
                )
            if key is not None:
                return requests.get(
                    f"{documents}/{key}",
                    params={"fields": "title,tier", "read_consistency": "read_index"},
                    timeout=30,
                    **creds,
                )
            return requests.post(
                documents,
                json={"from": start, "to": end, "fields": ["title", "tier"]},
                timeout=30,
                **creds,
            )

        def allowed(response, *, owner_rows=sources):
            assert response.status_code == expected, (surface, response.status_code)
            if filtered:
                assert hidden["title"] not in response.text
            if embedding:
                page = response.json()["responses"][0]
                assert projected_winner(page, owner_rows), page["hits"]["hits"]
            elif graph:
                result = response.json()["responses"][0]
                nodes = result["graph_results"]["walk"]["nodes"]
                assert len(nodes) == len(owner_rows)
                assert {node["key"]: node["document"] for node in nodes} == {
                    k: {"title": row["title"]} for k, row in owner_rows.items()
                }
            elif ranked:
                result = response.json()["responses"][0]
                hits = result["hits"]["hits"]
                assert int(result["hits"]["total"]["value"]) == len(owner_rows)
                assert sorted(h["_id"] for h in hits) == sorted(owner_rows)
                for hit in hits:
                    source = owner_rows[hit["_id"]]
                    assert hit["_source"] == source
                    snippets = [
                        part["text"].lower() for part in hit["_highlights"]["title"]
                    ]
                    assert any(
                        source["tier"] in text and "marker" in text for text in snippets
                    ), snippets
                buckets = result["aggregations"]["tiers"]["buckets"]
                assert sorted(
                    (b["key"], int(b["doc_count"])) for b in buckets
                ) == sorted((row["tier"], 1) for row in owner_rows.values())
            elif joining:
                result = response.json()["responses"][0]
                profile = result["profile"]["join"]
                assert profile["strategy_used"] == "broadcast"
                if projected:
                    expected_sources = {
                        "order-a": {"body": "shipment"},
                        "order-b": {"body": "shipment"},
                    }
                    if owner_rows:
                        expected_sources["order-a"][f"{table}.title"] = visible["title"]
                    else:
                        assert visible["title"] not in response.text
                    hits = result["hits"]["hits"]
                    assert len(hits) == int(result["hits"]["total"]["value"]) == 2
                    assert {h["_id"]: h["_source"] for h in hits} == expected_sources
                    assert int(profile["right_rows_scanned"]) == len(owner_rows)
                    assert int(profile["rows_matched"]) == len(owner_rows)
                    assert int(profile["rows_unmatched_left"]) == 2 - len(owner_rows)
                    return
                want = {"order-a": (visible["tier"], visible["title"])}
                if not filtered:
                    want["order-b"] = (hidden["tier"], hidden["title"])
                hits = result["hits"]["hits"]
                assert len(hits) == len(want) == int(profile["rows_matched"])
                assert {
                    h["_id"]: (
                        h["_source"][f"{table}.tier"],
                        h["_source"][f"{table}.title"],
                    )
                    for h in hits
                } == want
            elif key is not None and expected == 200:
                assert response.json() == visible
            elif expected == 404:
                assert visible["title"] not in response.text
            else:
                rows = [json.loads(line) for line in response.text.splitlines() if line]
                want = [] if surface == "empty" else [{"_id": "doc-a", **visible}]
                if not filtered:
                    want.append({"_id": "doc-b", **hidden})
                assert rows == want

        def denied(response, statuses):
            assert "X-Antfly-Version" not in response.headers
            private = (
                visible["title"],
                hidden["title"],
                "doc-a",
                "doc-b",
                "doc-missing",
                "order-a",
                "order-b",
                "shipment",
                '"_id"',
                '"tier"',
                '"rows_matched"',
                '"rows_unmatched_left"',
                '"customer_tier"',
                f'"{table}.title"',
                "bronze",
                '"_score"',
                '"_distance"',
                '"_index_scores"',
                '"dense"',
                '"doc_count"',
                '"nodes"',
                '"edges"',
                '"document"',
                "gold",
                "silver",
            )
            _assert_query_withheld(response, private, statuses)

        allowed(fetch())
        replaced = reads.during(
            match, replace_filter, fetch, expected, owner_method, at_reply=at_reply
        )
        denied(replaced, (403,))
        # The projected left join keeps the stricter policy in force. Require
        # an authorized retry and then revoke the key on a completed empty page.
        current_rows = {} if projected else sources
        allowed(fetch(), owner_rows=current_rows)

        if surface == "ranked_reply_unfiltered" or graph or embedding:
            # Narrow the grant during a completed owner page. The same bearer
            # must obtain a fresh one-hit page, including a different top
            # result for the vector query.
            if embedding:
                tier, narrowed_rows = "gold", {"doc-a": visible}
                excluded, marker, step = "doc-b", "silver", "embedding-filter"
            else:
                tier, narrowed_rows = "silver", {"doc-b": hidden}
                excluded, marker = "doc-a", "gold"
                step = "graph-filter" if graph else "ranked-filter"
            changed = reads.during(
                match,
                lambda: api.put(policy, {"term": {"tier": tier}}),
                fetch,
                200,
                "POST",
                at_reply=True,
            )
            denied(changed, (403,))
            restricted = reads.during(
                lambda path, body: match(path, body, owner_rows=narrowed_rows),
                lambda: None,
                fetch,
                200,
                "POST",
                at_reply=True,
            )
            allowed(restricted, owner_rows=narrowed_rows)
            assert excluded not in restricted.text
            assert marker not in restricted.text.lower()
            api.delete(policy)
            restored = reads.during(
                match, lambda: None, fetch, 200, "POST", at_reply=True
            )
            allowed(restored)
            _record_revocation(request, step, changed, restricted, restored)

        if surface == "get_present":
            # Leave the new filter active after a successful owner GET.
            # This same bearer must switch to a filtered lookup on its next
            # request, including when a previously visible row is absent.
            changed = reads.during(
                lambda path, body: bool(body) and match(path, b""),
                lambda: api.put(policy, {"term": {"tier": "silver"}}),
                fetch,
                200,
                "GET",
                at_reply=True,
            )
            denied(changed, (403,))

            def narrowed(document, status):
                starts = {i: len(log) for i, log in reads.traffic.items()}
                response = reads.during(
                    lambda path, body: match(
                        path, body, key=document, owner_method="POST"
                    ),
                    lambda: None,
                    lambda: fetch(key=document),
                    status,
                    "POST",
                )
                # A successful retry cannot excuse an unfiltered attempt.
                for i, log in reads.traffic.items():
                    for method, path, _, _ in log[starts[i] :]:
                        if path.startswith(prefix) and "/document" in path:
                            assert method == "POST" and path.endswith("/document-read")
                assert response.status_code == status
                return response

            absent = narrowed("doc-a", 404)
            assert "X-Antfly-Version" not in absent.headers
            assert visible["title"] not in absent.text
            permitted = narrowed("doc-b", 200)
            assert permitted.json() == hidden
            api.delete(policy)
            restored = reads.during(match, lambda: None, fetch, 200, "GET")
            allowed(restored)
            _record_revocation(
                request, "point-filter", changed, absent, permitted, restored
            )

        def revoke_key():
            api.delete(f"{keys}/{token['key_id']}")

        withdrawn = reads.during(
            lambda path, body: match(path, body, owner_rows=current_rows),
            revoke_key,
            fetch,
            expected,
            owner_method,
            at_reply=at_reply,
        )
        denied(withdrawn, (401, 403))

        # Authentication must stop the retry before any owner dispatch,
        # including a different transport or a dropped credential filter.
        def is_owner_read(path, _body):
            if graph and path.startswith("/internal/v1/groups/") and "/tables/" in path:
                # The graph source and its targets can have different owners.
                return (
                    "/graph-" in path
                    or path.endswith(("/query", "/retained-read"))
                    or "/document" in path
                )
            return path.startswith(prefix) and (
                "/document" in path
                or path.endswith(("/query", "/vector-worker", "/retained-read"))
            )

        retry, dispatched = reads.observe_during(
            is_owner_read,
            lambda: None,
            fetch,
        )
        denied(retry, (401,))
        assert not dispatched.done(), surface
        allowed(fetch(as_owner=True), owner_rows=current_rows)
        # Both intercepted owner replies matched the same status. Record it
        # alongside the gateway outcomes only after the fresh owner control.
        record_property(
            f"remote_document_grant.{surface}",
            f"{cluster.data_backend}:{owner_method}:{expected}:{replaced.status_code}:"
            f"{withdrawn.status_code}:{retry.status_code}",
        )

    check("ranked_reply")
    check("present", key="doc-a")
    check("hidden", key="doc-b", expected=404)
    check("missing", key="doc-missing", expected=404)
    check("page")
    check("empty")
    check("join_source")
    check("join_left_reply")
    api.delete(policy)
    check("ranked_reply_unfiltered", filtered=False)
    check("unfiltered", filtered=False)
    check("get_present", key="doc-a", filtered=False)
    check("get_missing", key="doc-missing", expected=404, filtered=False)
    check("join_unfiltered", filtered=False)
    check("graph_reply", filtered=False)
    check("embedding_reply", filtered=False)
    for case in statements.cases():
        _check_remote_statement(cluster, reads, request, case)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("backend", ("raft", "quepaxa"))
def test_encrypted_voter_read_grant_rejoin(request, monkeypatch, backend):
    from conftest import _isolate_owner_workspace
    from encrypted_volumes import encrypted_image, record_volume_evidence
    from voter_read_grants import exercise

    if backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1":
        pytest.skip("set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or Path(binary).name != "antfly":
        pytest.skip("requires the packaged antfly CLI")
    with (
        encrypted_image("grant-cluster") as work,
        encrypted_image("grant-receiver") as receiver,
        monkeypatch.context() as isolated,
    ):
        _isolate_owner_workspace(isolated, work)
        for name in ("RAFT", "QUEPAXA"):
            isolated.delenv(f"ANTFLY_{name}_DATA_SNAPSHOT_SCOPE", raising=False)
        receipt = exercise(binary, backend, work, receiver)
    record_volume_evidence(request)
    request.node.user_properties.append(
        ("voter_read_grants", json.dumps(receipt, sort_keys=True))
    )
