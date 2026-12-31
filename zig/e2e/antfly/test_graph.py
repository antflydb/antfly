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

"""Portable graph E2E tests adapted from the Go antfly suite."""

from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier

import pytest
import requests
import conftest as harness
from catalog_mutations import mutate_owned_resource
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    internal_service_headers,
    ready_index_status,
)
from helpers import (
    assert_created_index,
    json_doc,
    post_dag_batch,
    query_hits_total_value,
    upsert,
    wait_until,
)

from replication_recovery_workload import assert_workload_state, withhold_batch_reply

from test_backup_restore import (
    ThreeByThreeBackupCluster,
    _admit_table_split,
    _batch_cluster_docs_when_writable,
    _create_cluster_table_when_admitted,
    _create_full_roster_table,
    _exercise_online_document_merge,
    _quepaxa_backend,
    _replication_backends,
    _seed_cluster_docs_when_writable,
    both_replication_backends,
    three_by_three_backup_cluster as replicated_cluster_fixture,
)
from test_managed_raft_upgrade import record_traffic

from test_online_merge_recovery import (
    DagWorkProbe,
    dag_work_links as work_links_fixture,
    owner_link_fault as replica_link_fault,
)

three_by_three_backup_cluster = replicated_cluster_fixture
owner_link_fault = replica_link_fault
dag_work_links = work_links_fixture

pytestmark = pytest.mark.reuse_antfly_process


def _create_index(api, table_name: str, index_name: str, payload: dict) -> dict:
    if hasattr(api, "create_index"):
        return api.create_index(table_name, index_name, payload)
    return api.post(f"/tables/{table_name}/indexes/{index_name}", payload)


def _graph_result(result: dict, name: str) -> dict | None:
    responses = result.get("responses", [])
    if not responses:
        return None
    return responses[0].get("graph_results", {}).get(name)


def _graph_identity_keys(identities: list[dict]) -> list[str]:
    return [identity["key"] for identity in identities]


def _query_graph_result(api, table_name: str, payload: dict, name: str) -> dict | None:
    return _graph_result(api.query_table(table_name, payload), name)


def _wait_for_graph_result(
    api,
    table_name: str,
    payload: dict,
    name: str,
    predicate,
    *,
    timeout_s: float = 120.0,
    interval_s: float = 0.5,
):
    return wait_until(
        lambda: (
            result
            if (result := _query_graph_result(api, table_name, payload, name))
            is not None
            and predicate(result)
            else None
        ),
        timeout_s=timeout_s,
        interval_s=interval_s,
    )


def _two_hop_documents_ready(api, table_name: str, payload: dict) -> dict | None:
    result = _query_graph_result(api, table_name, payload, "two_hop")
    if result is None:
        return None
    rows = result.get("rows", [])
    return (
        result if rows and all(alias in rows[0] for alias in ("a", "b", "c")) else None
    )


def _try_batch_write(api, table_name: str, **kwargs) -> dict | None:
    try:
        return api.batch_write(table_name, **kwargs)
    except requests.RequestException:
        return None


def _try_query_table(api, table_name: str, payload: dict) -> dict | None:
    try:
        return api.query_table(table_name, payload)
    except requests.RequestException:
        return None


def _try_create_table(api, table_name: str, **kwargs) -> dict | None:
    try:
        return api.create_table(table_name, **kwargs)
    except requests.RequestException:
        return None


def _create_stateful_table(api, table_name: str, **kwargs) -> dict:
    created = wait_until(
        lambda: _try_create_table(api, table_name, **kwargs),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert created is not None
    return created


@pytest.mark.fresh_antfly_process
def test_raft_free_catalog_rejects_dag_admission(monkeypatch, request):
    monkeypatch.delenv("ANTFLY_E2E_STATEFUL_RAFT", raising=False)
    if os.environ.get("ANTFLY_STATEFUL_URL"):
        pytest.skip("requires a test-owned Raft-free standalone process")
    api = request.getfixturevalue("stateful_api")
    name = f"dag_unsupported_{time.time_ns()}"
    path = f"/tables/{name}"
    index = {"type": "graph", "edge_types": [{"name": "parent", "topology": "dag"}]}
    response = api._request("POST", path, {"indexes": {"taxonomy": index}})
    assert response.status_code == 400, response.text
    assert api._request("GET", path).status_code == 404
    _create_stateful_table(api, name, num_shards=1)
    response = api._request("POST", f"{path}/indexes/taxonomy", index)
    assert response.status_code == 400, response.text
    assert api._request("GET", f"{path}/indexes/taxonomy").status_code == 404


@pytest.fixture
def dag_raft_api(monkeypatch, request):
    monkeypatch.setenv("ANTFLY_E2E_STATEFUL_RAFT", "1")
    return request.getfixturevalue("stateful_api")


@pytest.mark.fresh_antfly_process
def test_stateful_dag_activation_preserves_existing_edges_and_atomic_reparenting(
    dag_raft_api,
):
    api = dag_raft_api
    table = f"dag_taxonomy_{time.time_ns()}"
    _create_stateful_table(api, table, num_shards=2)
    # Two initial ranges split at the literal key "80".
    root, remote, local = "00-root", "f0-remote", "20-local"
    _batch_write_stateful(api, table, inserts={root: {"parents": [remote, local]}})
    _create_index(
        api,
        table,
        "taxonomy",
        {
            "type": "graph",
            "edge_types": [
                {"name": "broader", "field": "parents", "topology": "dag"},
                {"name": "requires", "field": "needs", "topology": "dag"},
            ],
        },
    )

    def queryable():
        try:
            return ready_index_status(
                api.get_index(table, "taxonomy"), until="queryable"
            )
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 503:
                return None
            raise

    ready = wait_until(
        queryable,
        timeout_s=120,
        interval_s=0.5,
        retry_not_found=True,
    )
    assert ready, api.get_index(table, "taxonomy")
    path = f"/tables/{table}/batch"
    for key, parent in ((remote, root), (local, root), ("self", "self")):
        response = api._request("POST", path, {"inserts": {key: {"parents": parent}}})
        assert response.status_code == 409, response.text
        assert response.json()["code"] == "graph_cycle", response.text

    # The domains admit opposite directions in their union. Both participate
    # in the same cross-shard commit and independently reject a reversal.
    accepted = api.batch_write(
        table, inserts={root: {"needs": remote}, remote: {"parents": root}}
    )
    inverse = api._request(
        "POST", path, {"inserts": {remote: {"parents": root, "needs": root}}}
    )
    assert inverse.status_code == 409 and inverse.json()["code"] == "graph_cycle", (
        inverse.text
    )
    assert accepted["inserted"] == 2
    opposite = api._request("POST", path, {"inserts": {root: {"parents": remote}}})
    assert opposite.status_code == 409, opposite.text
    assert opposite.json()["code"] == "graph_cycle"

    # The existing field edge and an explicitly owned contribution share the
    # same immutable constraint domain.
    explicit = {"_edges": {"taxonomy": {"broader": [{"target": remote}]}}}
    rejected = api._request("POST", path, {"inserts": {root: explicit}})
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["code"] == "graph_cycle"

    # An edge-only command changes the artifact and leaves the document's
    # independently owned field contribution in the same constraint domain.
    third = "22-third"
    extra = {"_edges": {"taxonomy": {"broader": [{"target": third}]}}}
    assert api.batch_write(table, inserts={remote: extra})["status"] == "committed"
    assert api.lookup_key(table, remote)["parents"] == root
    for start in (third, root):
        response = api._request("POST", path, {"inserts": {start: {"parents": remote}}})
        assert (
            response.status_code == 409 and response.json()["code"] == "graph_cycle"
        ), response.text

    barrier = Barrier(2)

    def contend(source, target):
        barrier.wait(timeout=10)
        return requests.post(
            f"{api.url}{path}",
            headers=api.s.headers,
            json={"inserts": {source: {"parents": target}}},
            timeout=30,
        )

    x, y = "01-left", "f1-right"
    with ThreadPoolExecutor(max_workers=2) as workers:
        pair = [workers.submit(contend, x, y), workers.submit(contend, y, x)]
        responses = [task.result() for task in pair]
    assert sum(response.ok for response in responses) <= 1, [r.text for r in responses]
    # A busy owner can defer either prepare. Serial retries must settle on
    # exactly one accepted orientation and a semantic rejection of its inverse.
    first = api._request("POST", path, {"inserts": {x: {"parents": y}}})
    second = api._request("POST", path, {"inserts": {y: {"parents": x}}})
    accepted, rejected = (first, second) if first.ok else (second, first)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["status"] == "committed"
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["code"] == "graph_cycle"

    if api.supports_restart:
        api.restart_server()
        assert wait_until(
            queryable, timeout_s=120, interval_s=0.5, retry_not_found=True
        )
        rejected = api._request("POST", path, {"inserts": {root: explicit}})
        assert rejected.status_code == 409, rejected.text
        assert rejected.json()["code"] == "graph_cycle"

    api.delete_index(table, "taxonomy")

    def retired():
        response = api._request("POST", path, {"inserts": {root: {"parents": remote}}})
        if response.ok:
            return response.json()
        # Metadata deletion and retirement of both source catalogs can occur
        # on different maintenance passes. The old domain enforces until then.
        assert response.status_code in (409, 503), response.text
        return None

    assert wait_until(retired, timeout_s=120, interval_s=0.5)["inserted"] == 1


def _generated_dag_index_config():
    return {
        "type": "graph",
        "edge_types": [{"name": "broader", "field": "parents", "topology": "dag"}],
        "source": {
            "artifact": "relations",
            "path": "$",
            "nodes": {
                "source": "{{ _item.source }}",
                "target": "{{ _item.target }}",
            },
            "edge": {"type": "broader", "edge_id": "{{ _doc.key }}"},
        },
        "artifact": {
            "name": "relations",
            "kind": "asset",
            "source": {"type": "field", "value": "relations"},
            "content_type": "application/json",
        },
    }


@pytest.fixture
def generated_dag(dag_raft_api):
    api = dag_raft_api
    table = f"dag_publication_{time.time_ns()}"
    _create_stateful_table(api, table, num_shards=2)
    root, leaf, fact = "00-root", "f0-leaf", "f1-fact"
    _batch_write_stateful(
        api, table, inserts={root: {"parents": leaf, "relations": []}}
    )
    _create_index(
        api,
        table,
        "taxonomy",
        _generated_dag_index_config(),
    )

    def ready():
        response = api._request("GET", f"/tables/{table}/indexes/taxonomy")
        if response.status_code in (404, 503):
            return None
        response.raise_for_status()
        return ready_index_status(response.json(), until="queryable")

    assert wait_until(ready, timeout_s=120, interval_s=0.5), api.get_index(
        table, "taxonomy"
    )

    # The fact's source row can commit. Only its generated publication cycles.
    def relation(source, target):
        return {"relations": [{"source": source, "target": target}]}

    def inspection(key):
        path = f"/tables/{table}/documents/{key}/artifacts/taxonomy?detail=raw"
        response = api._request("GET", path)
        if response.status_code in (404, 503):
            return None
        response.raise_for_status()
        manifest = response.json()
        if manifest.get("route_type") == "graph_publication_inspection":
            return json.loads(manifest["manifest_json"])
        return None

    return api, table, root, leaf, fact, relation, inspection


def _graph_upload_admissions(traffic):
    admissions = {}
    for stream in traffic:
        for method, _, status, body in stream:
            if method != "POST" or status != 200 or not body:
                continue
            command = body.get("sql_prepared_mutate", {}).get("operation", {})
            admit = command.get("admit", {})
            if admit.get("identity", {}).get("kind") != "graph_commit":
                continue
            sources = [
                p for p in admit["participants"] if p["dag"].get("publication_upload")
            ]
            if sources:
                assert len(sources) == 1
                identity = json.dumps(admit["identity"]["operation_id"])
                assert admissions.setdefault(identity, sources[0]) == sources[0]
    return admissions


@pytest.mark.fresh_antfly_process
@pytest.mark.parametrize(
    "profile", ("legacy-opt-out", "metadata-unavailable", "previous-metadata", "ready")
)
def test_generated_dag_upload_journal_rollout(profile, monkeypatch, request):
    if os.environ.get("ANTFLY_STATEFUL_URL"):
        pytest.skip("requires a test-owned metadata and data process")
    if profile == "previous-metadata":
        previous = os.environ.get("ANTFLY_PRE_GRAPH_JOURNAL_BIN")
        if not previous:
            pytest.skip("Set ANTFLY_PRE_GRAPH_JOURNAL_BIN to a preserved package")
        previous = harness.resolve_binary_path(previous)
        current = harness.resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
        )
        assert os.path.isfile(previous) and os.path.isfile(current)
        assert not os.path.samefile(previous, current)
        original_metadata_command = harness._metadata_command

        def metadata_command(_binary, **kwargs):
            return original_metadata_command(previous, **kwargs)

        monkeypatch.setattr(harness, "_metadata_command", metadata_command)
    journal_route = "/internal/v1/catalog/graph-publication-journal-readiness"
    catalog_route = "/internal/v1/system-catalog"
    original_command = harness._data_command
    traffic = []
    denied_readiness = []

    with ExitStack() as cleanup:

        def deny(path, _):
            if path == journal_route and profile == "metadata-unavailable":
                denied_readiness.append(path)
                return True
            return False

        def data_command(*args, **kwargs):
            port = int(kwargs["metadata_admin_base_uri"].rsplit(":", 1)[1])
            proxy, attempts = record_traffic(
                cleanup,
                port,
                catalog_route,
                deny=deny,
                keep_alive=True,
            )
            traffic.append(attempts)
            return original_command(
                *args, **{**kwargs, "metadata_admin_base_uri": proxy}
            )

        monkeypatch.setattr(harness, "_data_command", data_command)
        monkeypatch.setenv(
            "ANTFLY_ARTIFACT_UPLOAD_JOURNAL",
            "0" if profile == "legacy-opt-out" else "1",
        )
        api, table, root, leaf, fact, relation, inspection = request.getfixturevalue(
            "generated_dag"
        )
        api.batch_write(table, inserts={fact: relation(leaf, root)})

        def rejected():
            report = inspection(fact)
            return report if report and report.get("latest_rejection") else None

        rejection = wait_until(rejected, timeout_s=120, interval_s=0.5)
        assert rejection and rejection["latest_rejection"]["code"] == "graph_cycle", (
            api.debug_logs()
        )
        api.batch_write(table, inserts={fact: relation(leaf, "30-other")})

        def repaired():
            report = inspection(fact)
            return report if report and report["output_status"] == "repaired" else None

        assert wait_until(repaired, timeout_s=120, interval_s=0.5), api.debug_logs()
        admissions = _graph_upload_admissions(traffic)
        observed_readiness = [
            status
            for stream in traffic
            for method, path, status, _ in stream
            if method == "POST" and path == journal_route
        ]
        if profile == "ready":
            assert 200 in observed_readiness, api.debug_logs()
        elif profile == "previous-metadata":
            assert observed_readiness and set(observed_readiness) <= {404, 405, 426}, (
                api.debug_logs()
            )
        else:
            assert not observed_readiness, api.debug_logs()
        assert bool(denied_readiness) == (profile == "metadata-unavailable"), (
            api.debug_logs()
        )
        assert len(admissions) >= 2, api.debug_logs()
        # This test owns one table. Metadata records its physical name.
        assert len({source["table_name"] for source in admissions.values()}) == 1
        for source in admissions.values():
            assert source["dag"].get("standby_journal", False) == (profile == "ready")


@pytest.mark.slow
def test_generated_dag_upload_journal_waits_for_older_data_voter(monkeypatch, request):
    previous = os.environ.get("ANTFLY_PRE_GRAPH_JOURNAL_BIN")
    if not previous:
        pytest.skip("Set ANTFLY_PRE_GRAPH_JOURNAL_BIN to a preserved package")
    previous = harness.resolve_binary_path(previous)
    current = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    assert os.path.isfile(previous) and os.path.isfile(current)
    assert not os.path.samefile(previous, current)
    previous_index = 2
    previous_store = previous_index + 4
    upgraded = False
    original_command = ThreeByThreeBackupCluster._data_command
    monkeypatch.setenv("ANTFLY_ARTIFACT_UPLOAD_JOURNAL", "1")

    with ExitStack() as cleanup, requests.Session() as session:
        traffic = []
        proxies = {}
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def data_command(cluster, index):
            command = original_command(cluster, index)
            if index == previous_index and not upgraded:
                command[0] = previous
            for i, option in enumerate(command):
                if option != "--metadata-api":
                    continue
                original_url = command[i + 1]
                if original_url not in proxies:
                    port = int(original_url.rsplit(":", 1)[1])
                    proxy, observed = record_traffic(
                        cleanup, port, "/internal/v1/system-catalog", keep_alive=True
                    )
                    proxies[original_url] = proxy
                    traffic.append(observed)
                command[i + 1] = proxies[original_url]
            return command

        monkeypatch.setattr(ThreeByThreeBackupCluster, "_data_command", data_command)
        cluster = request.getfixturevalue("three_by_three_backup_cluster")
        table, root, leaf, fact = "graph_mixed_voters", "0:root", "z:leaf", "z:fact"
        _create_cluster_table_when_admitted(
            cluster,
            session,
            table,
            {"num_shards": 3, "indexes": {"taxonomy": _generated_dag_index_config()}},
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()

        def broadcast_read(path):
            for url in cluster.data_api_urls:
                try:
                    response = session.get(url + path, timeout=3)
                except (requests.ConnectionError, requests.Timeout):
                    continue
                if response.status_code not in (404, 503):
                    response.raise_for_status()
                    return response.json()
            return None

        def ready():
            value = broadcast_read(f"/tables/{table}/indexes/taxonomy")
            return value and ready_index_status(value, until="queryable")

        assert wait_until(ready, timeout_s=120), cluster.debug_logs()
        _seed_cluster_docs_when_writable(
            cluster, session, table, {root: {"parents": leaf, "relations": []}}
        )

        def capability(index):
            url = f"http://127.0.0.1:{cluster.data_raft_ports[index]}/internal/v1/capabilities"
            response = session.get(url, timeout=5)
            response.raise_for_status()
            return response.json()["data_raft_batch_protocol_version"]

        assert capability(previous_index) < 93
        assert capability(0) >= 93
        metadata_leader = cluster.metadata_stable_leader_id(timeout_s=30)
        assert metadata_leader

        def snapshot():
            return cluster.metadata_snapshot(metadata_leader - 1)

        source_group = next(
            int(row["group_id"])
            for row in snapshot()["ranges"]
            if int(row["table_id"]) == cluster.table_ids[table]
            and row["start_key"] <= fact
            and (row["end_key"] is None or fact < row["end_key"])
        )

        def current_leader():
            return next(
                (
                    int(row["leader_store_id"])
                    for row in snapshot()["merged_group_statuses"]
                    if int(row["group_id"]) == source_group
                    and row["leader_known"]
                    and int(row["leader_store_id"]) not in (0, previous_store)
                ),
                None,
            )

        def stop_previous():
            process = cluster.data_procs[previous_index]
            process.kill()
            process.wait(timeout=10)

        if not current_leader():
            stop_previous()
            assert wait_until(current_leader, timeout_s=60), cluster.debug_logs()
            cluster.restart_crashed_node(metadata=False, index=previous_index)
        assert wait_until(current_leader, timeout_s=60), cluster.debug_logs()

        def relation(target):
            return {fact: {"relations": [{"source": leaf, "target": target}]}}

        def publication(state):
            manifest = broadcast_read(
                f"/tables/{table}/documents/{fact}/artifacts/taxonomy?detail=raw"
            )
            if (
                manifest
                and manifest.get("route_type") == "graph_publication_inspection"
            ):
                report = json.loads(manifest["manifest_json"])
                if report["output_status"] == state:
                    return report
            return None

        _seed_cluster_docs_when_writable(cluster, session, table, relation(root))
        rejected = wait_until(
            lambda: (
                report
                if (report := publication("missing")) and report.get("latest_rejection")
                else None
            ),
            timeout_s=120,
        )
        assert rejected and rejected["latest_rejection"]["code"] == "graph_cycle", (
            cluster.debug_logs()
        )
        legacy = _graph_upload_admissions(traffic)
        assert legacy and all(
            not row["dag"].get("standby_journal", False) for row in legacy.values()
        )

        stop_previous()
        upgraded = True
        cluster.restart_crashed_node(metadata=False, index=previous_index)
        assert capability(previous_index) >= 93
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()
        _seed_cluster_docs_when_writable(cluster, session, table, relation("2:other"))
        assert wait_until(lambda: publication("repaired"), timeout_s=120), (
            cluster.debug_logs()
        )
        admissions = _graph_upload_admissions(traffic)
        new = [row for identity, row in admissions.items() if identity not in legacy]
        assert new and all(row["dag"].get("standby_journal", False) for row in new), (
            cluster.debug_logs()
        )


@pytest.mark.fresh_antfly_process
def test_stateful_dag_generated_candidate_against_existing_field_edge(generated_dag):
    api, table, root, leaf, fact, relation, inspection = generated_dag

    def output(state):
        def poll():
            report = inspection(fact)
            return report if report and report["output_status"] == state else None

        return wait_until(poll, timeout_s=120, interval_s=0.5)

    cyclic = relation(leaf, root)
    assert api.batch_write(table, inserts={fact: cyclic})["inserted"] == 1
    missing = output("missing")
    assert missing and missing["latest_rejection"]["code"] == "graph_cycle"
    assert api.lookup_key(table, fact)["relations"] == cyclic["relations"]

    other = "30-other"
    assert (
        api.batch_write(table, inserts={fact: relation(leaf, other)})["inserted"] == 1
    )
    assert output("repaired")
    assert api.batch_write(table, inserts={fact: cyclic})["inserted"] == 1
    stale = output("stale")
    assert (
        stale
        and stale["latest_rejection"]["candidate"]
        != missing["latest_rejection"]["candidate"]
    )
    # The old valid edge still participates until the replacement is accepted.
    path = f"/tables/{table}/batch"
    response = api._request("POST", path, {"inserts": {other: {"parents": leaf}}})
    assert response.status_code == 409 and response.json()["code"] == "graph_cycle", (
        response.text
    )
    # Reversing the same producer's accepted edge is legal in one replacement.
    assert (
        api.batch_write(table, inserts={fact: relation(other, leaf)})["inserted"] == 1
    )
    assert output("repaired")

    # Make both candidates eligible at the same committed source revision.
    # The owners process their uploads independently on different shards.
    left, right = "10-left-fact", "f2-right-fact"
    x, y = "31-x", "f3-y"
    assert (
        api.batch_write(table, inserts={left: relation(x, y), right: relation(y, x)})[
            "inserted"
        ]
        == 2
    )

    def losing_candidate():
        reports = [inspection(left), inspection(right)]
        rejected = [
            i
            for i, report in enumerate(reports)
            if report and report["output_status"] == "missing"
        ]
        assert len(rejected) <= 1, reports
        return (left, right)[rejected[0]] if rejected else None

    losing = wait_until(losing_candidate, timeout_s=120, interval_s=0.5)
    assert losing
    source, target = (x, y) if losing == left else (y, x)
    response = api._request("POST", path, {"inserts": {source: {"parents": target}}})
    assert response.status_code == 409 and response.json()["code"] == "graph_cycle", (
        response.text
    )
    # The losing producer must release its replay position for the next
    # document on that same source shard.
    _race_generated_and_explicit_opponents(generated_dag, generated=f"{losing}-next")


@pytest.mark.fresh_antfly_process
def test_stateful_dag_generated_and_explicit_opponents(generated_dag):
    _race_generated_and_explicit_opponents(generated_dag)


def _race_generated_and_explicit_opponents(generated_dag, generated="f4-mixed-fact"):
    api, table, _, _, _, relation, inspection = generated_dag
    path = f"/tables/{table}/batch"
    src, dst = "32-fwd", "f5-back"
    barrier = Barrier(2)

    def submit(document, value):
        barrier.wait(timeout=10)
        return requests.post(
            f"{api.url}{path}",
            headers=api.s.headers,
            json={"inserts": {document: value}},
            timeout=30,
        )

    inverse = {"_edges": {"taxonomy": {"broader": [{"target": src}]}}}
    with ThreadPoolExecutor(max_workers=2) as workers:
        generated_write = workers.submit(submit, generated, relation(src, dst))
        explicit_write = workers.submit(submit, dst, inverse)
        fact_result, explicit_result = generated_write.result(), explicit_write.result()

    # A transient source reservation can defer the row itself. Retry only
    # confirmed validation deferrals, preserving the original competing values.
    def settled(response, key, value):
        def retry():
            nonlocal response
            if (
                response.status_code == 503
                and response.json().get("code") == "graph_constraint_not_ready"
            ):
                response = api._request("POST", path, {"inserts": {key: value}})
                return None
            return (response,)

        result = wait_until(retry, timeout_s=60, interval_s=0.5)
        assert result, response.text
        return result[0]

    fact_result = settled(fact_result, generated, relation(src, dst))
    explicit_result = settled(explicit_result, dst, inverse)
    assert fact_result.status_code == 201, fact_result.text
    if explicit_result.status_code == 201:

        def generated_lost():
            report = inspection(generated)
            return report if report and report["output_status"] == "missing" else None

        assert wait_until(generated_lost, timeout_s=120, interval_s=0.5)
    else:
        assert explicit_result.status_code == 409, explicit_result.text
        assert explicit_result.json()["code"] == "graph_cycle"


@pytest.mark.slow
@both_replication_backends
def test_hosted_cross_shard_dag_survives_authority_loss(
    dag_work_links, three_by_three_backup_cluster
):
    from test_hourly_statement import statement_read_time

    cluster = three_by_three_backup_cluster
    table = "dag_leader_loss"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        index = {
            "type": "graph",
            "edge_types": [{"name": "broader", "field": "parents", "topology": "dag"}],
        }
        config = {"num_shards": 3}
        if cluster.backend == "raft":
            config["indexes"] = {"taxonomy": index}
        _create_cluster_table_when_admitted(cluster, session, table, config)
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()
        path = f"/tables/{table}"
        if cluster.backend == "quepaxa":
            placed = cluster.metadata_snapshot(0, request_timeout_s=10)
            table_id = cluster.table_ids[table]
            shards = sorted(
                (
                    shard
                    for shard in placed["ranges"]
                    if int(shard["table_id"]) == table_id
                ),
                key=lambda shard: shard["start_key"],
            )
            _assign_dag_work_owners(
                cluster, session, table, placed, shards, dag_work_links
            )
            added = session.post(
                f"{cluster.data_api_urls[0]}{path}/indexes/taxonomy",
                json=index,
                timeout=30,
            )
            assert added.status_code == 201, added.text

        def ready():
            cluster.assert_processes_alive()
            try:
                response = session.get(
                    f"{cluster.data_api_urls[0]}{path}/indexes/taxonomy", timeout=5
                )
            except (requests.Timeout, requests.ConnectionError):
                return None
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            return ready_index_status(response.json(), until="queryable")

        assert wait_until(ready, timeout_s=120), cluster.debug_logs()
        first, middle, last = "0:first", "8:middle", "z:last"
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {first: {"parents": middle}, middle: {"parents": last}},
        )
        # Exercise the same remove/add before and after leadership changes.
        _seed_cluster_docs_when_writable(
            cluster, session, table, {middle: {}, last: {"parents": first}}
        )
        _seed_cluster_docs_when_writable(
            cluster, session, table, {last: {}, middle: {"parents": last}}
        )
        metadata_node = 0
        if cluster.backend == "raft":
            metadata_leader = cluster.metadata_stable_leader_id(timeout_s=30)
            assert metadata_leader
            metadata_node = metadata_leader - 1

        def snapshot():
            return cluster.metadata_snapshot(metadata_node)

        ranges = sorted(
            (
                r
                for r in snapshot()["ranges"]
                if int(r["table_id"]) == cluster.table_ids[table]
            ),
            key=lambda r: r["start_key"],
        )
        for key, shard in zip((first, middle, last), ranges, strict=True):
            assert key >= shard["start_key"] and (
                shard["end_key"] is None or key < shard["end_key"]
            )
        if cluster.backend == "quepaxa":
            cluster.restart_cold_majority(metadata=False)
            live_voters = cluster.data_node_ids[1:]
            new = live_voters[0]
        else:
            group = int(ranges[0]["group_id"])
            old = int(cluster.wait_for_group_leader(group)["leader_store_id"])
            live_voters = [voter for voter in cluster.data_node_ids if voter != old]
            process = cluster.data_procs[old - 4]
            process.kill()
            process.wait(timeout=10)

            def successor():
                return next(
                    (
                        int(s["leader_store_id"])
                        for s in snapshot()["merged_group_statuses"]
                        if int(s["group_id"]) == group
                        and s["leader_known"]
                        and int(s["leader_store_id"]) not in (0, old)
                    ),
                    None,
                )

            new = wait_until(successor, timeout_s=60)
            assert new, cluster.debug_logs()
        url = f"{cluster.data_api_urls[new - 4]}{path}/batch"

        def write(documents):
            return post_dag_batch(
                session, url, {"inserts": documents}, timeout_s=60, request_s=15
            )

        result = write({last: {"parents": first}})
        assert result.status_code == 409 and result.json()["code"] == "graph_cycle", (
            result.text
        )
        # This edge also existed before failover. Distinguish the new commit.
        reparented = {"parents": first, "marker": "after-cycle"}
        result = write({middle: {}, last: reparented})
        assert result.status_code in (201, 202), result.text
        outcome = result.json()
        assert outcome["inserted"] == 2, result.text
        if result.status_code == 202:
            assert outcome["status"] == "committed_pending", result.text

        def row_visible(voter, key, expected_parent):
            response = session.get(
                f"{cluster.data_api_urls[voter - 4]}{path}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=10,
            )
            if response.status_code in (404, 503):
                return False
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            return response.json().get("parents") == expected_parent

        # Point reads can succeed while an unresolved vote still caps the
        # statement time. The whole roster must publish the later commit.
        expected_groups = {int(shard["group_id"]) for shard in ranges}

        def published_reparent(voter):
            response = session.post(
                f"{cluster.data_api_urls[voter - 4]}{path}/query",
                json={
                    "query": {"match_all": {}},
                    "fields": ["parents", "marker"],
                    "limit": 3,
                    "profile": True,
                },
                timeout=15,
            )
            response.raise_for_status()
            (page,) = response.json()["responses"]
            assert page["status"] == 200, response.text
            statement_read_time(page, 3, "published")
            assert {s["group_id"] for s in page["shard_reads"]} == expected_groups
            rows = {h["_id"]: h.get("_source") or {} for h in page["hits"]["hits"]}
            assert not (
                rows.get(middle, {}).get("parents") == last
                and rows.get(last, {}).get("parents") == first
            ), rows
            if "marker" not in rows.get(last, {}):
                return False
            assert rows == {first: {"parents": middle}, middle: {}, last: reparented}
            return True

        # A committed-pending response must converge without resubmitting.
        for voter in live_voters:
            assert wait_until(
                lambda: (
                    row_visible(voter, middle, None)
                    and row_visible(voter, last, first)
                    and published_reparent(voter)
                ),
                timeout_s=90,
            ), cluster.debug_logs()


@pytest.mark.slow
@_replication_backends(data_voters=5)
@pytest.mark.parametrize(
    ("owner_link_fault", "interruption"),
    [
        ("dag_source_commit_reply", "lost_reply"),
        ("dag_source_commit_reply", "blocked_delivery"),
        ("dag_source_cleanup_reply", "lost_cleanup"),
    ],
    indirect=["owner_link_fault"],
)
def test_hosted_dag_transactions_across_replica_sets(
    owner_link_fault, three_by_three_backup_cluster, interruption
):
    cluster = three_by_three_backup_cluster
    narrow, wide = "dag_three_voters", "dag_five_voters"
    replica_counts = {narrow: 3, wide: 5}
    base = cluster.data_api_urls[0]
    fault = owner_link_fault
    fault.heal()

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, narrow, {"num_shards": 1})
        _create_full_roster_table(cluster, session, wide, {"num_shards": 1})
        groups = {}
        for table, count in replica_counts.items():
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(
                    table, shard_count=1, replica_count=count
                ),
                timeout_s=90,
            )
            assert topology is not None, cluster.debug_logs()
            _, (groups[table],) = topology
            _add_taxonomy_to_hosted_table(cluster, session, base, table)
            _seed_cluster_docs_when_writable(cluster, session, table, {"target": {}})

        snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
        members = {
            table: {
                int(intent["record"]["local_node_id"])
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            }
            for table, group in groups.items()
        }
        assert members[narrow] < members[wide], members

        def submit(endpoint, batch):
            return post_dag_batch(
                session,
                f"{endpoint}/batch",
                {"tables": batch, "sync_level": "write"},
                timeout_s=60,
            )

        initial = {
            table: {"inserts": {"source": {"parents": "target"}}}
            for table in replica_counts
        }
        # Start the ingress after placement so both groups must be routed.
        versions = {}
        with cluster.additional_data_frontend() as (frontend, log, _):
            if interruption in ("lost_reply", "lost_cleanup"):
                fault.heal_with_lost_reply()
                observed_fault = fault.reply_dropped
            else:
                with fault.lock:
                    fault.held_dag_group = str(groups[wide])
                observed_fault = fault.dag_resolution_blocked
            if interruption == "lost_cleanup":
                # An anonymous caller cannot safely repeat this request. Once
                # every barrier is met, losing a cleanup reply must not turn
                # the terminal result back into unresolved delivery.
                response = session.post(
                    f"{frontend}/batch",
                    json={"tables": initial, "sync_level": "full_index"},
                    timeout=30,
                )
            else:
                response = submit(frontend, initial)

            def diagnostic():
                return (
                    f"{response.status_code} {response.text}\n{log.read_text()}\n"
                    f"{fault.failed_responses()}\n{cluster.debug_logs()}"
                )

            assert observed_fault.wait(5), diagnostic()
            assert response.status_code in (201, 202), diagnostic()
            if interruption == "blocked_delivery":
                assert response.status_code == 202, diagnostic()
            result = response.json()
            if response.status_code == 202:
                assert result["status"] == "committed_recovery_pending", response.text
            for table in initial:
                assert result["tables"][table]["inserted"] == 1, response.text
            if interruption == "lost_cleanup":
                assert response.status_code == 201, diagnostic()
                assert result["status"] == "committed", diagnostic()
                for table in initial:
                    read = session.get(
                        f"{base}/tables/{table}/documents/source",
                        params={"consistency": "read_index"},
                        timeout=10,
                    )
                    assert read.status_code == 200, (read.text, diagnostic())
                    assert read.json() == {"parents": "target"}, read.text
                    versions[table] = read.headers["X-Antfly-Version"]
                    assert versions[table]

        # Remove one voter from the narrow group and one exclusive to the
        # wide group. Cold-open the catalog as well, while the delivery fault
        # is still held and the original ingress process is gone.
        stopped = {min(members[narrow]), min(members[wide] - members[narrow])}
        survivors = members[wide] - stopped
        cluster.restart_cold_majority(metadata=True, voters=(1, 2))
        cluster.restart_cold_majority(
            metadata=False, voters=tuple(node - 4 for node in sorted(survivors))
        )
        with fault.lock:
            fault.held_dag_group = None

        def visible(voter, table, key, expected):
            response = session.get(
                f"{cluster.data_api_urls[voter - 4]}/tables/{table}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=10,
            )
            if response.status_code in (404, 503):
                return False
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            if (
                key == "source"
                and expected == {"parents": "target"}
                and table in versions
            ):
                assert response.headers["X-Antfly-Version"] == versions[table]
            return response.json() == expected

        for table, voters in members.items():
            for voter in sorted(voters & survivors):
                assert wait_until(
                    lambda: visible(voter, table, "source", {"parents": "target"}),
                    timeout_s=60,
                ), cluster.debug_logs()

        # An invalid reversal in one table may not publish the valid change
        # in the other table. Enter on a voter that mounts only the wide table.
        endpoint = cluster.data_api_urls[min(survivors - members[narrow]) - 4]
        cycle_batch = {
            narrow: {"inserts": {"target": {"parents": "source"}}},
            wide: {"inserts": {"target": {"marker": "must-not-commit"}}},
        }
        if cluster.backend == "quepaxa" and interruption == "blocked_delivery":
            with fault.lock:
                fault.dag_evidence_group = groups[narrow]
            try:
                # One submission must reach cycle validation even though the
                # first evidence endpoint closes without a reply.
                cycle = session.post(
                    f"{endpoint}/batch",
                    json={"tables": cycle_batch, "sync_level": "write"},
                    timeout=30,
                )
                with fault.lock:
                    evidence_attempts = tuple(fault.dag_evidence_attempts)
                    evidence_replies = tuple(fault.dag_evidence_replies)
                assert len(evidence_attempts) == 2 and any(
                    status == 200 and voter != evidence_attempts[0]
                    for voter, status in evidence_replies
                ), (
                    evidence_attempts,
                    evidence_replies,
                    sorted(stopped),
                    cycle.status_code,
                    cycle.text,
                    cluster.debug_logs(),
                )
            finally:
                with fault.lock:
                    fault.dag_evidence_group = None
        else:
            cycle = submit(endpoint, cycle_batch)
        assert cycle.status_code == 409 and cycle.json()["code"] == "graph_cycle", (
            f"{cycle.status_code} {cycle.text}\n{fault.failed_responses()}\n"
            f"{cluster.debug_logs()}"
        )
        for table, voters in members.items():
            for voter in sorted(voters & survivors):
                assert wait_until(
                    lambda: visible(voter, table, "target", {}), timeout_s=60
                ), cluster.debug_logs()

        # The recovered transaction must release its source intents and graph
        # locks. Reparent those same sources through the surviving gateway.
        reparent = {
            table: {"inserts": {"source": {"parents": "new-target"}, "new-target": {}}}
            for table in replica_counts
        }
        if cluster.backend == "quepaxa" and interruption == "lost_reply":
            # This gateway cannot read the narrow group's reservation
            # locally. Close one read after its durable vote. A single
            # submission must recover the identical vote on another voter.
            with fault.lock:
                fault.dag_vote_group = groups[narrow]
            try:
                reparented = session.post(
                    f"{endpoint}/batch",
                    json={"tables": reparent, "sync_level": "write"},
                    timeout=30,
                )
            finally:
                with fault.lock:
                    fault.dag_vote_group = None
                    replies = tuple(fault.dag_vote_replies)
            assert len(replies) == 2, (
                reparented.status_code,
                reparented.text,
                cluster.debug_logs(),
            )
            (first, original), (second, recovered) = replies
            assert first != second and original == recovered
            assert json.loads(original)["external_vote_hex"]
        else:
            reparented = submit(endpoint, reparent)
        assert reparented.status_code in (201, 202), (
            reparented.text,
            cluster.debug_logs(),
        )
        for table, voters in members.items():
            for voter in sorted(voters & survivors):
                assert wait_until(
                    lambda: visible(voter, table, "source", {"parents": "new-target"}),
                    timeout_s=60,
                ), cluster.debug_logs()
                assert wait_until(
                    lambda: visible(voter, table, "new-target", {}), timeout_s=60
                ), cluster.debug_logs()


@_replication_backends()
@pytest.mark.parametrize("owner_link_fault", ["dag_source_seal_reply"], indirect=True)
def test_hosted_dag_retry_after_lost_prepare_reply(
    owner_link_fault, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = "dag_prepare_reply"
    prior = {"parents": "target"}
    updated = {"parents": "new-target"}
    mutation = {
        "tables": {table: {"inserts": {"source": updated, "new-target": {}}}},
        "sync_level": "write",
    }
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _seed_cluster_docs_when_writable(
            cluster, session, table, {"source": prior, "target": {}}
        )
        _add_taxonomy_to_hosted_table(cluster, session, cluster.data_api_urls[0], table)

        # Route the source seal through the proxy from a non-voting gateway.
        with cluster.additional_data_frontend() as (frontend, log, _):
            owner_link_fault.heal_with_lost_reply()
            response = session.post(f"{frontend}/batch", json=mutation, timeout=30)
            assert owner_link_fault.reply_dropped.is_set(), (
                response.text,
                log.read_text(),
                cluster.debug_logs(),
            )
            assert response.status_code == 503, (response.text, log.read_text())
            aborted = response.json()
            assert aborted["status"] == "aborted" and aborted["retryable"] is True
            assert aborted["code"] == "transaction_precommit_aborted", aborted

        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        gateway = cluster.data_api_urls[1]

        def lookup(key, status):
            def attempt():
                response = session.get(
                    f"{gateway}/tables/{table}/documents/{key}",
                    params={"consistency": "read_index"},
                    timeout=10,
                )
                if response.status_code in (503, 504):
                    return None
                assert response.status_code == status, response.text
                return response

            result = wait_until(
                attempt, timeout_s=30, ready_when=lambda r: r is not None
            )
            assert result is not None, cluster.debug_logs()
            return result

        assert lookup("source", 200).json() == prior
        lookup("new-target", 404)
        retried = session.post(f"{gateway}/batch", json=mutation, timeout=30)
        assert retried.status_code in (201, 202), (retried.text, cluster.debug_logs())
        assert lookup("source", 200).json() == updated
        assert lookup("new-target", 200).json() == {}


def _add_taxonomy_to_hosted_table(cluster, session, base, table):
    url = f"{base}/tables/{table}/indexes/taxonomy"
    added = session.post(
        url,
        json={
            "type": "graph",
            "edge_types": [{"name": "parent", "field": "parents", "topology": "dag"}],
        },
        timeout=30,
    )
    assert added.status_code == 201, (added.text, cluster.debug_logs())

    def ready():
        response = session.get(url, timeout=10)
        if response.status_code in (404, 503):
            return None
        response.raise_for_status()
        return ready_index_status(response.json(), until="queryable")

    assert wait_until(ready, timeout_s=120), cluster.debug_logs()


def _remove_hosted_taxonomy(cluster, session, base, table):
    def verify(index):
        config = index["config"]
        assert config["name"] == "taxonomy" and config["type"] == "graph", config
        assert config["edge_types"] == [
            {"name": "parent", "field": "parents", "topology": "dag"}
        ], config

    mutate_owned_resource(
        session,
        f"{base}/tables/{table}/indexes/taxonomy",
        method="DELETE",
        verify=verify,
        assert_alive=cluster.assert_processes_alive,
    )


def _add_hosted_dag_index(cluster, session, table, documents):
    _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
    assert wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1),
        timeout_s=90,
    )
    _seed_cluster_docs_when_writable(cluster, session, table, documents)
    path = f"/tables/{table}/indexes/links"
    added = session.post(
        f"{cluster.data_api_urls[0]}{path}",
        json={
            "type": "graph",
            "edge_types": [{"name": "parent", "field": "parents", "topology": "dag"}],
        },
        timeout=30,
    )
    assert added.status_code == 201, added.text
    return path


@both_replication_backends
def test_hosted_dag_activation_recovers_cycle_rejection(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        path = _add_hosted_dag_index(
            cluster,
            session,
            "dag_activation_recovery",
            {"left": {"parents": "right"}, "right": {"parents": "left"}},
        )

        def rejected(voter):
            result = session.get(f"{cluster.data_api_urls[voter]}{path}", timeout=5)
            if result.status_code in (404, 503):
                return False
            result.raise_for_status()
            status = result.json()["status"]
            if status["readiness_state"] != "failed":
                return False
            assert "graph_cycle" in status["error"], status
            assert not status["milestones"]["queryable"]["reached"], status
            return True

        assert wait_until(lambda: rejected(0), timeout_s=90), cluster.debug_logs()
        cluster.restart_cold_majority(metadata=False)
        for voter in (1, 2):
            assert wait_until(lambda: rejected(voter), timeout_s=60), (
                cluster.debug_logs()
            )


@_replication_backends(data_voters=6)
@pytest.mark.parametrize(
    "owner_link_fault", ["dag_activation_source_fences"], indirect=True
)
def test_hosted_dag_source_rejects_stale_activation_fences(
    owner_link_fault, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = "dag_source_fence"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 2})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=2, replica_count=3
            ),
            timeout_s=90,
        ), cluster.debug_logs()
        snapshot = cluster.metadata_snapshot(0)
        authority, source = sorted(
            (
                shard
                for shard in snapshot["ranges"]
                if int(shard["table_id"]) == cluster.table_ids[table]
            ),
            key=lambda shard: shard["start_key"],
        )
        assert "0:root" < authority["end_key"] <= "z:child"
        groups = [int(shard["group_id"]) for shard in (authority, source)]
        rosters = [
            {
                int(intent["record"]["local_node_id"])
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            }
            for group in groups
        ]
        assert len(rosters) == 2 and rosters[0].isdisjoint(rosters[1]), rosters
        seed = _seed_cluster_docs_when_writable(
            cluster, session, table, {"0:root": {}, "z:child": {"parents": "0:root"}}
        )
        base = f"{cluster.data_api_urls[0]}/tables/{table}"
        response = session.post(
            f"{base}/indexes/links",
            json={
                "type": "graph",
                "edge_types": [
                    {"name": "parent", "field": "parents", "topology": "dag"}
                ],
            },
            timeout=30,
        )
        assert response.status_code == 201, (response.text, cluster.debug_logs())

        last_index = None

        def queryable():
            nonlocal last_index
            response = session.get(f"{base}/indexes/links", timeout=5)
            last_index = (response.status_code, response.text[:4096])
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            return ready_index_status(response.json(), until="queryable")

        assert wait_until(queryable, timeout_s=90), (
            last_index,
            seed,
            rosters,
            owner_link_fault.unknown_attempt,
            owner_link_fault.stale_acquire,
            owner_link_fault.failed_responses()[-8:],
            cluster.debug_logs(),
        )
        assert owner_link_fault.unknown_attempt == (409, "GraphConstraintNotReady")
        assert owner_link_fault.stale_acquire == (409, "GraphConstraintRevisionChanged")

        response = session.post(
            f"{base}/batch",
            json={"inserts": {"0:root": {"parents": "z:child"}}},
            timeout=30,
        )
        assert response.status_code == 409, (response.text, cluster.debug_logs())
        assert response.json()["code"] == "graph_cycle", response.text
        # Enter through a voter outside the child's roster. A busy read of
        # its binding after a rejected cycle must not require a repeat POST.
        endpoint = cluster.data_api_urls[min(rosters[0]) - cluster.data_node_ids.start]
        with owner_link_fault.lock:
            owner_link_fault.dag_evidence_group = groups[1]
        try:
            committed = session.post(
                f"{endpoint}/tables/{table}/batch",
                json={"inserts": {"z:child": {"parents": []}}, "sync_level": "write"},
                timeout=30,
            )
        finally:
            with owner_link_fault.lock:
                owner_link_fault.dag_evidence_group = None
                reads = tuple(owner_link_fault.binding_reads)
                replies = tuple(owner_link_fault.dag_evidence_replies)
        assert reads, cluster.debug_logs()
        assert committed.status_code == 201, (committed.text, cluster.debug_logs())
        assert committed.json()["status"] == "committed", committed.text
        assert len(reads) >= 2 and reads[0][1] and reads[0] == reads[1]
        assert any(status == 200 for _, status in replies), replies


@both_replication_backends
def test_hosted_dag_backfill_publishes_existing_edges(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    table = "dag_backfill_existing"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _add_hosted_dag_index(
            cluster,
            session,
            table,
            {"source": {"parents": ["target"]}, "target": {}},
        )
        query = {
            "graph_queries": {
                "parents": {
                    "index": "links",
                    "traverse": {
                        "start": {"keys": ["source"]},
                        "edge_types": ["parent"],
                        "max_depth": 1,
                    },
                }
            },
            "limit": 10,
        }

        def published(voter, expected):
            response = session.post(
                f"{cluster.data_api_urls[voter]}/tables/{table}/query",
                json=query,
                timeout=10,
            )
            if response.status_code == 503:
                return False
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            graph = _graph_result(response.json(), "parents")
            return (
                graph is not None
                and {node["key"] for node in graph.get("nodes", [])} == expected
            )

        assert wait_until(lambda: published(0, {"target"}), timeout_s=90), (
            cluster.debug_logs()
        )

        # The DAG contributes only an optimistic read. The ordinary audit
        # table is the sole mutation source and needs no graph authority.
        audit = "dag_backfill_audit"
        _create_cluster_table_when_admitted(cluster, session, audit, {"num_shards": 1})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(audit, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _seed_cluster_docs_when_writable(
            cluster, session, audit, {"accepted": {"n": 0}}
        )

        def observed(name, key, voter=0):
            row = session.get(
                f"{cluster.data_api_urls[voter]}/tables/{name}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=10,
            )
            assert row.status_code == 200, row.text
            return row.json(), row.headers["X-Antfly-Version"]

        original = observed(table, "source")

        def guarded_write(n, additional_reads=()):
            return session.post(
                f"{cluster.data_api_urls[0]}/transactions/commit",
                json={
                    "sync_level": "write",
                    "read_set": [
                        *additional_reads,
                        {"table": table, "key": "source", "version": original[1]},
                    ],
                    "tables": {audit: {"inserts": {"accepted": {"n": n}}}},
                },
                timeout=30,
            )

        committed = guarded_write(1)
        assert committed.status_code == 200, committed.text
        result = committed.json()
        assert result["status"] == "committed", result
        assert result["tables"][audit]["inserted"] == 1, result
        assert result["tables"][table]["inserted"] == 0, result
        assert observed(table, "source") == original
        accepted = observed(audit, "accepted")
        assert accepted[0] == {"n": 1}

        def mutate(voter, documents, expected_status):
            def attempt():
                response = session.post(
                    f"{cluster.data_api_urls[voter]}/tables/{table}/batch",
                    json={"inserts": documents},
                    timeout=30,
                )
                if (
                    response.status_code == 503
                    and response.json().get("code") == "graph_constraint_not_ready"
                ):
                    return None
                assert response.status_code == expected_status, (
                    f"{response.text}\n{cluster.debug_logs()}"
                )
                return response

            result = wait_until(
                attempt, timeout_s=60, ready_when=lambda r: r is not None
            )
            assert result is not None, cluster.debug_logs()
            if expected_status == 409:
                assert result.json()["code"] == "graph_cycle", result.text

        mutate(0, {"source": {"parents": ["target", "leaf"]}, "leaf": {}}, 201)
        reverse = {"target": {"parents": ["source"]}}
        mutate(0, reverse, 409)
        explicit = {"_edges": {"links": {"parent": [{"target": "source"}]}}}
        mutate(0, {"target": explicit}, 409)
        assert wait_until(lambda: published(0, {"target", "leaf"}), timeout_s=60), (
            cluster.debug_logs()
        )

        # Reuse the captured version after reparenting. A stale guard must
        # abort the other table's write without even advancing its version.
        current = observed(table, "source")
        assert current[1] != original[1]
        stale = guarded_write(2)
        assert stale.status_code == 409, stale.text
        rejected = stale.json()
        assert rejected["status"] == "aborted", rejected
        conflict = rejected["conflict"]
        assert conflict["kind"] == "version_conflict", conflict
        assert (conflict["table"], conflict["key"]) == (table, "source")
        assert str(conflict["expected_version"]) == original[1]
        assert str(conflict["current_version"]) == current[1]
        assert observed(audit, "accepted") == accepted

        # HTTP preflight observed the stale second guard directly. Only
        # a later participant-level rejection lacks a predicate ordinal.
        target_version = observed(table, "target")[1]
        multi = guarded_write(
            3, [{"table": table, "key": "target", "version": target_version}]
        )
        assert multi.status_code == 409, multi.text
        assert multi.json()["status"] == "aborted", multi.text
        reason = multi.json()["conflict"]
        assert reason["kind"] == "version_conflict", reason
        assert (reason["table"], reason["key"]) == (table, "source")
        assert str(reason["expected_version"]) == original[1]
        assert str(reason["current_version"]) == current[1]
        assert reason.get("participant") is None, reason
        assert observed(audit, "accepted") == accepted

        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        for voter in (1, 2):
            assert wait_until(
                lambda: published(voter, {"target", "leaf"}), timeout_s=60
            ), cluster.debug_logs()
            assert observed(audit, "accepted", voter) == accepted
        mutate(1, reverse, 409)
        for voter in (1, 2):
            target = session.get(
                f"{cluster.data_api_urls[voter]}/tables/{table}/documents/target",
                params={"consistency": "read_index"},
                timeout=10,
            )
            assert target.status_code == 200, (target.text, cluster.debug_logs())
            assert "parents" not in target.json(), target.text


@both_replication_backends
def test_identified_batch_replays_across_dag_index_activation(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "identified_dag_activation"
    path = f"/tables/{table}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology is not None, cluster.debug_logs()
        _, (group,) = topology
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {"source": {"counter": 0, "parents": ["target"]}, "target": {}},
        )

        def increment(amount):
            return {
                "sync_level": "write",
                "transforms": [
                    {
                        "key": "source",
                        "operations": [
                            {"op": "$inc", "path": "counter", "value": amount}
                        ],
                    }
                ],
            }

        headers = {"Idempotency-Key": f"{group}:increment-before-activation"}

        class LostReply(requests.ConnectionError):
            pass

        def discard_committed_reply(response, **_):
            assert response.status_code == 201, (response.text, cluster.debug_logs())
            assert response.json()["status"] == "committed", response.text
            response.close()
            raise LostReply

        with pytest.raises(LostReply):
            session.post(
                f"{cluster.data_api_urls[0]}{path}/batch",
                headers=headers,
                json=increment(1),
                hooks={"response": discard_committed_reply},
                timeout=30,
            )

        _add_taxonomy_to_hosted_table(cluster, session, cluster.data_api_urls[0], table)

        base = cluster.data_api_urls[1]

        def replay(amount, expected_status, *, key=headers):
            last_response = None

            def attempt():
                nonlocal last_response
                response = session.post(
                    f"{base}{path}/batch",
                    headers=key,
                    json=increment(amount),
                    timeout=10,
                )
                last_response = (response.status_code, response.text)
                if response.status_code == 503:
                    return None
                assert response.status_code == expected_status, (
                    response.text,
                    cluster.debug_logs(),
                )
                return response

            result = wait_until(
                attempt, timeout_s=45, ready_when=lambda r: r is not None
            )
            assert result is not None, (last_response, cluster.debug_logs())
            return result

        assert replay(1, 201).json()["status"] == "committed"
        assert (
            replay(2, 409).text
            == "Idempotency-Key was already used for a different batch"
        )
        row = session.get(
            f"{base}{path}/documents/source",
            params={"consistency": "read_index"},
            timeout=10,
        )
        assert row.status_code == 200, row.text
        assert row.json() == {"counter": 1, "parents": ["target"]}, row.text

        dag_key = {"Idempotency-Key": f"{group}:increment-with-dag"}
        with pytest.raises(LostReply):
            session.post(
                f"{base}{path}/batch",
                headers=dag_key,
                json=increment(5),
                hooks={"response": discard_committed_reply},
                timeout=30,
            )
        assert replay(5, 201, key=dag_key).json()["status"] == "committed"

        cycle_key = {"Idempotency-Key": f"{group}:cycle"}
        cycle = {
            "sync_level": "write",
            "inserts": {"target": {"parents": ["source"]}},
        }

        def reject_cycle():
            response = session.post(
                f"{base}{path}/batch", headers=cycle_key, json=cycle, timeout=20
            )
            assert response.status_code == 409, (response.text, cluster.debug_logs())
            assert response.json()["code"] == "graph_cycle", response.text
            return response.json()

        rejection = reject_cycle()
        _remove_hosted_taxonomy(cluster, session, base, table)
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        base = cluster.data_api_urls[2]
        assert replay(1, 201).json()["status"] == "committed"
        assert replay(5, 201, key=dag_key).json()["status"] == "committed"
        assert (
            replay(6, 409, key=dag_key).text
            == "Idempotency-Key was already used for a different batch"
        )
        assert reject_cycle() == rejection
        row = session.get(
            f"{base}{path}/documents/source",
            params={"consistency": "read_index"},
            timeout=10,
        )
        assert row.status_code == 200, row.text
        assert row.json() == {"counter": 6, "parents": ["target"]}, row.text
        target = session.get(
            f"{base}{path}/documents/target",
            params={"consistency": "read_index"},
            timeout=10,
        )
        assert target.status_code == 200 and target.json() == {}, target.text


@both_replication_backends
@pytest.mark.parametrize("touch_both_ranges", [False, True], ids=["moved", "spanning"])
def test_identified_dag_receipt_survives_source_shard_split(
    three_by_three_backup_cluster,
    touch_both_ranges,
):
    _exercise_dag_split(three_by_three_backup_cluster, touch_both_ranges, active=False)


@both_replication_backends
def test_active_dag_survives_source_shard_split(three_by_three_backup_cluster):
    _exercise_dag_split(three_by_three_backup_cluster, True, active=True)


def _exercise_dag_split(cluster, touch_both_ranges, *, active):
    table = "identified_dag_split"
    parent, child = "0:parent", "z:child"
    keys = (parent, child) if touch_both_ranges else (child,)

    def increment(value):
        return {
            "sync_level": "write",
            "transforms": [
                {
                    "key": key,
                    "operations": [{"op": "$inc", "path": "counter", "value": value}],
                }
                for key in keys
            ],
        }

    with requests.Session() as session:
        base = cluster.data_api_urls[0]
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        initial = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert initial is not None, cluster.debug_logs()
        table_id, (group,) = initial
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {parent: {"counter": 0}, child: {"counter": 0, "parents": [parent]}},
        )
        _add_taxonomy_to_hosted_table(cluster, session, base, table)
        headers = {"Idempotency-Key": f"{group}:graph-before-split"}
        response = withhold_batch_reply(
            session, base, table, increment(1), headers=headers
        )
        assert response.status_code == 201, (response.text, cluster.debug_logs())
        expected_receipt = response.json()
        assert expected_receipt["status"] == "committed", response.text
        if not active:
            _remove_hosted_taxonomy(cluster, session, base, table)

        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {
                f"doc:{i:03d}": {
                    "payload": hashlib.shake_256(str(i).encode()).hexdigest(1024)
                }
                for i in range(96)
            },
        )
        # The initial DAG and its receipts can already exceed a size trigger.
        # Start this split only after the original commit and intervening writes.
        owner = cluster.wait_for_metadata_work_owner()
        _admit_table_split(
            session,
            cluster.metadata_admin_urls,
            cluster.metadata_snapshot_response,
            cluster.metadata_snapshot(owner, request_timeout_s=5),
            table_id,
            "doc:048",
            route=owner,
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=180,
        ), cluster.debug_logs()
        snapshot = cluster.metadata_snapshot(0)
        routed_groups = {
            key: int(shard["group_id"])
            for key in (parent, child)
            for shard in snapshot["ranges"]
            if int(shard["table_id"]) == table_id
            and shard["start_key"] <= key
            and (shard["end_key"] is None or key < shard["end_key"])
        }
        assert routed_groups[parent] == group != routed_groups[child], routed_groups

        def update_parents(gateway, source, parents):
            return post_dag_batch(
                session,
                f"{gateway}/tables/{table}/batch",
                {"inserts": {source: {"parents": parents}}, "sync_level": "full_index"},
            )

        def reject_cycle(gateway, source, target):
            response = update_parents(gateway, source, [target])
            assert response.status_code == 409, (response.text, cluster.debug_logs())
            assert response.json()["code"] == "graph_cycle", response.text

        if active:
            # The original edge moved to the child. It must still constrain
            # a write on the original range before either group restarts.
            reject_cycle(base, parent, child)

        cluster.restart_cold_majority(metadata=True)
        voters = (1, 2)
        cluster.restart_cold_majority(metadata=False, voters=voters)
        gateways = [cluster.data_api_urls[voter] for voter in voters]
        for base in gateways:
            path = f"{base}/tables/{table}"
            replay = session.post(
                f"{path}/batch", json=increment(1), headers=headers, timeout=30
            )
            assert replay.status_code == 201, (replay.text, cluster.debug_logs())
            assert replay.json() == expected_receipt
            conflict = session.post(
                f"{path}/batch", json=increment(2), headers=headers, timeout=30
            )
            assert conflict.status_code == 409, conflict.text
            assert (
                conflict.text
                == "Idempotency-Key was already used for a different batch"
            )
            unclaimed = session.post(
                f"{path}/batch",
                json=increment(2),
                headers={"Idempotency-Key": f"{group}:never-admitted"},
                timeout=30,
            )
            assert unclaimed.status_code == (400 if touch_both_ranges else 409), (
                unclaimed.text
            )
            if touch_both_ranges:
                assert (
                    "Idempotency-Key requires a single document shard" in unclaimed.text
                )
            else:
                assert unclaimed.text == "batch transaction conflicted"
            assert_workload_state(
                session,
                base,
                table,
                table_id,
                rows={
                    parent: {"counter": int(touch_both_ranges)},
                    child: {"counter": 1, "parents": [parent]},
                },
            )

        if active:
            # New child writes must reach that same ledger after recovery.
            base, other = gateways
            reject_cycle(base, parent, child)

            from test_hourly_statement import statement_read_time

            # A 202 is a commit. Never repeat it to wait for visibility.
            # Even a successful point read can precede DAG publication.
            # Require both gateways to see the new edge in the same
            # statement as the earlier changes on the other range.
            expected = {parent: [], child: [parent]}

            def published(gateway):
                result = session.post(
                    f"{gateway}/tables/{table}/query",
                    json={
                        "query": {"match_all": {}},
                        "fields": ["parents"],
                        "limit": 100,
                        "profile": True,
                    },
                    timeout=10,
                )
                if result.status_code in (503, 504):
                    return False
                assert result.status_code == 200, (result.text, cluster.debug_logs())
                (page,) = result.json()["responses"]
                assert page["status"] == 200, page
                statement_read_time(page, 2, "published")
                assert {s["group_id"] for s in page["shard_reads"]} == set(
                    routed_groups.values()
                )
                rows = {
                    hit["_id"]: (hit.get("_source") or {}).get("parents", [])
                    for hit in page["hits"]["hits"]
                    if hit["_id"] in expected
                }
                return rows == expected

            def set_parents(gateway, source, parents):
                response = update_parents(gateway, source, parents)
                assert response.status_code in (201, 202), (
                    response.text,
                    cluster.debug_logs(),
                )
                receipt = response.json()
                assert receipt["inserted"] == 1, receipt
                if response.status_code == 202:
                    assert receipt["status"] == "committed_pending", receipt
                expected[source] = parents
                assert wait_until(
                    lambda: published(base) and published(other), timeout_s=30
                ), cluster.debug_logs()

            set_parents(base, "z:grandchild", [child])
            reject_cycle(other, parent, "z:grandchild")
            # The physical handoff must also let the new writer remove
            # the original contribution. A stale copy would reject this
            # legal reversal, while a lost binding would admit the cycle.
            set_parents(base, child, [])
            set_parents(other, parent, ["z:grandchild"])
            reject_cycle(base, child, parent)


@both_replication_backends
@pytest.mark.parametrize("index_at_merge", ["retired", "active"])
def test_identified_dag_receipt_survives_online_merge(
    three_by_three_backup_cluster, index_at_merge
):
    cluster = three_by_three_backup_cluster
    key = "0:small"
    documents = {
        "0:large": {"title": "donor companion"},
        key: {"counter": 0, "parents": ["8:base"]},
        "8:base": {"title": "receiver"},
        "z:untouched": {"title": "unrelated range"},
    }
    donor = None
    donor_admission = None
    # Use the nominated identity even if publication retires the transition
    # before our first metadata poll. The merge helper checks both parents.
    transition_id = time.time_ns()
    receiver_id = None
    headers = None
    receipt = None

    def increment(amount):
        return {
            "sync_level": "write",
            "transforms": [
                {
                    "key": key,
                    "operations": [{"op": "$inc", "path": "counter", "value": amount}],
                }
            ],
        }

    def commit_before_merge(cluster, session, table, rows):
        nonlocal donor, donor_admission, headers, receipt
        base = cluster.data_api_urls[0]

        def find_donor_placement():
            for snapshot in cluster.metadata_snapshots():
                if snapshot is None:
                    continue
                for shard in snapshot["ranges"]:
                    if (
                        int(shard["table_id"]) == cluster.table_ids[table]
                        and shard["start_key"] <= key
                        and (shard["end_key"] is None or key < shard["end_key"])
                    ):
                        group = int(shard["group_id"])
                        for intent in snapshot["placement_intents"]:
                            record = intent["record"]
                            if (
                                int(record["group_id"]) == group
                                and int(record["local_node_id"])
                                == cluster.data_node_ids[1]
                            ):
                                return group, int(intent["store_id"])
            return None

        placement = wait_until(find_donor_placement, timeout_s=20)
        assert placement is not None, cluster.debug_logs()
        donor, store_id = placement
        donor_admission = {
            "group_id": donor,
            "node_id": cluster.data_node_ids[1],
            "store_id": store_id,
        }
        _add_taxonomy_to_hosted_table(cluster, session, base, table)
        headers = {"Idempotency-Key": f"{donor}:dag-before-merge"}
        response = withhold_batch_reply(
            session, base, table, increment(1), headers=headers
        )
        if response.status_code == 202:
            assert response.json()["status"] == "committed_pending", response.text

            def completed():
                retry = session.post(
                    f"{base}/tables/{table}/batch",
                    headers=headers,
                    json=increment(1),
                    timeout=10,
                )
                if retry.status_code == 202:
                    assert retry.json()["status"] == "committed_pending", retry.text
                    return None
                return retry

            response = wait_until(completed, timeout_s=60)
            assert response is not None, cluster.debug_logs()
        assert response.status_code == 201, (response.text, cluster.debug_logs())
        receipt = response.json()
        assert receipt["status"] == "committed", receipt
        rows[key]["counter"] = 1
        if index_at_merge == "retired":
            _remove_hosted_taxonomy(cluster, session, base, table)

    def observe_admitted_merge(
        cluster, _table_id, actual_donor, receiver, _table, _rows
    ):
        nonlocal receiver_id
        assert actual_donor == donor
        receiver_id = receiver

    table = _exercise_online_document_merge(
        cluster,
        documents=documents,
        before_merge=commit_before_merge,
        after_accept=observe_admitted_merge,
        expect_statement=True,
        statement_transition_id=transition_id,
    )
    table_id = cluster.table_ids[table]
    assert receipt is not None and headers is not None
    assert donor_admission is not None and receiver_id is not None
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    with requests.Session() as session:

        def replica_admission(placement):
            admission = session.post(
                f"{cluster.metadata_admin_urls[1]}/internal/v1/system-catalog",
                headers={
                    **internal_service_headers(),
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                json={"quepaxa_replica_admission": placement},
                timeout=10,
            )
            assert admission.status_code == 200, (admission.text, cluster.debug_logs())
            return admission.json()

        if cluster.backend == "quepaxa":
            # Observe a live placement on this cold store before checking that
            # neither the public route nor the retained merge can reopen the donor.
            live = replica_admission({**donor_admission, "group_id": receiver_id})
            assert (
                live is not None and int(live["genesis"]["group_id"]) == receiver_id
            ), live
            assert replica_admission(donor_admission) is None
            assert (
                replica_admission({**donor_admission, "retained_merge": transition_id})
                is None
            )

        for base in cluster.data_api_urls[1:]:
            assert_workload_state(session, base, table, table_id, rows=documents)
            path = f"{base}/tables/{table}/batch"
            replay = session.post(path, headers=headers, json=increment(1), timeout=30)
            assert replay.status_code == 201, (replay.text, cluster.debug_logs())
            assert replay.json() == receipt
            conflict = session.post(
                path, headers=headers, json=increment(2), timeout=30
            )
            assert conflict.status_code == 409, conflict.text
            assert (
                conflict.text
                == "Idempotency-Key was already used for a different batch"
            )
            assert_workload_state(session, base, table, table_id, rows=documents)


@both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault", ["identified_graph_admission"], indirect=True
)
def test_identified_dag_reservation_rejects_after_index_removal(
    owner_link_fault, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = "unadmitted_identified_dag"
    path = f"/tables/{table}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        _, (group,) = topology
        _seed_cluster_docs_when_writable(
            cluster, session, table, {"source": {"counter": 0}}
        )
        base = cluster.data_api_urls[1]
        _add_taxonomy_to_hosted_table(cluster, session, base, table)
        headers = {"Idempotency-Key": f"{group}:unadmitted-increment"}
        batch = {
            "sync_level": "write",
            "transforms": [
                {
                    "key": "source",
                    "operations": [{"op": "$inc", "path": "counter", "value": 1}],
                }
            ],
        }
        changed = {
            **batch,
            "transforms": [
                {
                    "key": "source",
                    "operations": [{"op": "$inc", "path": "counter", "value": 2}],
                }
            ],
        }

        def assert_conflict(origin):
            conflict = session.post(
                f"{origin}{path}/batch", headers=headers, json=changed, timeout=20
            )
            assert conflict.status_code == 409, conflict.text
            assert (
                conflict.text
                == "Idempotency-Key was already used for a different batch"
            )

        # The shard has accepted the reservation when the coordinator submits
        # the graph admission. Stop only that submission on every catalog route.
        assert not owner_link_fault.observed()
        pending = session.post(
            f"{base}{path}/batch", headers=headers, json=batch, timeout=30
        )
        assert owner_link_fault.observed(), (pending.text, cluster.debug_logs())
        assert pending.status_code == 409, (pending.text, cluster.debug_logs())
        assert pending.json()["code"] == "transaction_outcome_unknown", pending.text
        assert pending.json()["retryable"] is True, pending.text
        # No registry record can account for this collision. The applied
        # shard reservation itself must already own the original fingerprint.
        assert_conflict(base)
        owner_link_fault.heal()
        _remove_hosted_taxonomy(cluster, session, base, table)

        def rejection(origin):
            def attempt():
                reply = session.post(
                    f"{origin}{path}/batch", headers=headers, json=batch, timeout=20
                )
                if reply.status_code == 503:
                    return None
                assert reply.status_code == 409, (reply.text, cluster.debug_logs())
                assert reply.json()["code"] == "graph_index_removed", reply.text
                return reply.json()

            result = wait_until(attempt, timeout_s=45)
            assert result, cluster.debug_logs()
            return result

        original = rejection(base)
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        base = cluster.data_api_urls[2]
        assert rejection(base) == original
        assert_conflict(base)
        response = session.get(
            f"{base}{path}/documents/source",
            params={"consistency": "read_index"},
            timeout=10,
        )
        assert response.status_code == 200, response.text
        assert response.json() == {"counter": 0}, response.text


def _assign_dag_work_owners(cluster, session, table, snapshot, shards, links):
    groups = [int(shard["group_id"]) for shard in shards]
    assert len(set(groups)) == len(groups) <= len(cluster.data_procs)

    def probe(voter):
        return cluster.quepaxa_work_token(
            session, table, snapshot, groups[voter], voter
        )

    def aligned():
        tokens = []
        for voter, group in enumerate(groups):
            token = probe(voter)
            if token is None:
                owner = cluster.wait_for_group_work_owner(
                    session, table, group, snapshot=snapshot, timeout_s=20
                )
                if owner != voter:
                    # A whole-process pause also displaces work on shards
                    # already in place. Only this claimant should observe
                    # its incumbent as unavailable for this one group.
                    nodes = cluster.data_node_ids
                    with links.handoff(group, nodes[voter], nodes[owner]):
                        token = wait_until(
                            lambda: probe(voter), timeout_s=5, interval_s=0.25
                        )
                else:
                    token = probe(voter)
                if token is None:
                    return False
            tokens.append(token)

        # Background workers still race assignment. Require overlapping,
        # unchanged tokens including the original authority on voter 0.
        return all(probe(voter) == token for voter, token in enumerate(tokens))

    assert wait_until(aligned, timeout_s=20 * len(groups)), cluster.debug_logs()


def test_dag_batch_retries_only_explicit_precommit_failures(monkeypatch):
    from unittest.mock import Mock, call

    import helpers

    clock = Mock(monotonic=Mock(return_value=0))

    def sleep(delay):
        clock.monotonic.return_value += delay

    clock.sleep.side_effect = sleep
    monkeypatch.setattr(helpers, "time", clock)

    def refusal(**body):
        return Mock(status_code=503, json=Mock(return_value=body))

    aborted = refusal(
        code="transaction_precommit_aborted",
        retryable=True,
        status="aborted",
        retry_after_ms=1500,
    )
    pending = {"code": "graph_constraint_not_ready", "retryable": True}
    cycle = Mock(status_code=409, json=Mock(return_value={"code": "graph_cycle"}))
    session = Mock()
    batch = {"inserts": {"a": {"parents": "b"}}}
    graph_abort = dict(
        pending,
        status="aborted",
        error=pending["code"],
        message="Graph validation is temporarily unavailable.",
    )
    session.post.side_effect = [
        aborted,
        refusal(**pending),
        refusal(**graph_abort),
        cycle,
    ]
    assert post_dag_batch(session, "/batch", batch, timeout_s=4) is cycle
    assert clock.sleep.call_args_list == [call(1.5), call(1.0), call(1.0)]
    assert session.post.call_args_list == [
        call("/batch", json=batch, timeout=limit) for limit in (4, 2.5, 1.5, 0.5)
    ]

    for response in (
        aborted,  # Its backoff would consume the entire remaining deadline.
        Mock(status_code=202, json=Mock(return_value={"status": "committed_pending"})),
        refusal(**pending, mutation_outcome="unknown"),
        refusal(**pending, transaction_id="uncertain"),
        refusal(**graph_abort, transaction_id="uncertain"),
        refusal(**graph_abort, mutation_outcome="unknown"),
        refusal(**dict(graph_abort, status="committed")),
        refusal(**dict(graph_abort, error="other")),
        refusal(code="graph_constraint_not_ready", retryable=1),
        refusal(
            code="transaction_precommit_aborted", retryable=True, status="committed"
        ),
    ):
        session.post.side_effect = [response]
        assert post_dag_batch(session, "/batch", batch, timeout_s=1.5) is response
    session.post.side_effect = [requests.Timeout("lost reply")]
    with pytest.raises(requests.Timeout):
        post_dag_batch(session, "/batch", batch)
    assert clock.sleep.call_count == 3


def test_dag_assignment_rechecks_shards_displaced_by_a_later_handoff():
    links = DagWorkProbe()

    def blocked(group, claimant, owner, kind=11):
        body = (
            b"QPN1"
            + bytes([kind])
            + b"".join(i.to_bytes(8, "little") for i in (claimant, owner, group))
        )
        return links.block_peer("/quepaxa/v1/peer", body)

    class Cluster:
        data_procs = (0, 1, 2)
        data_node_ids = (4, 5, 6)

        def __init__(self):
            self.owners = {10: 0, 20: 0}
            self.moves = []

        def quepaxa_work_token(self, session, table, snapshot, group, voter):
            target = self.data_node_ids[voter]
            current = self.data_node_ids[self.owners[group]]
            if blocked(group, target, current):
                assert not blocked(30 - group, target, current)
                assert not blocked(group, current, target)
                assert not blocked(group, target, current, kind=1)
                self.moves.append((group, voter))
                self.owners[group] = voter
                if group == 20:
                    self.owners[10] = 2
            return (group, voter) if self.owners[group] == voter else None

        def wait_for_group_work_owner(self, session, table, group, **kwargs):
            return self.owners[group]

    cluster = Cluster()
    _assign_dag_work_owners(
        cluster, None, "dag", {}, [{"group_id": 10}, {"group_id": 20}], links
    )
    assert not blocked(10, 4, 6)
    assert cluster.moves == [(20, 1), (10, 0)]
    assert cluster.owners == {10: 0, 20: 1}


@both_replication_backends
@pytest.mark.parametrize("shard_count", [1, 2])
def test_hosted_generated_dag_publication(
    dag_work_links, three_by_three_backup_cluster, shard_count
):
    _exercise_hosted_generated_dag_publication(
        three_by_three_backup_cluster, shard_count, links=dag_work_links
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend(data_voters=6)], indirect=True
)
@pytest.mark.parametrize(
    "create_with_index", [True, False], ids=["at-create", "after-placement"]
)
def test_hosted_generated_dag_publication_disjoint(
    three_by_three_backup_cluster, create_with_index
):
    _exercise_hosted_generated_dag_publication(
        three_by_three_backup_cluster,
        2,
        disjoint=True,
        create_with_index=create_with_index,
    )


def _exercise_hosted_generated_dag_publication(
    cluster, shard_count, *, disjoint=False, create_with_index=False, links=None
):
    table = "generated_dag_publication"
    root, leaf, fact, other = "0:root", "z:leaf", "z:fact", "z:other"
    survivors = (1, 2)

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        config = {"num_shards": shard_count}
        if create_with_index:
            config["indexes"] = {"taxonomy": _generated_dag_index_config()}
        _create_cluster_table_when_admitted(cluster, session, table, config)
        assert wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=shard_count, replica_count=3
            ),
            timeout_s=90,
        ), cluster.debug_logs()
        if shard_count == 2:
            snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
            authority, source = sorted(
                (
                    r
                    for r in snapshot["ranges"]
                    if int(r["table_id"]) == cluster.table_ids[table]
                ),
                key=lambda r: r["start_key"],
            )
            assert root < authority["end_key"] <= fact
            assert source["start_key"] <= min(leaf, fact, other)
            assert authority["group_id"] != source["group_id"]
            if disjoint:
                rosters = [
                    sorted(
                        int(intent["record"]["local_node_id"])
                        - cluster.data_node_ids.start
                        for intent in snapshot["placement_intents"]
                        if intent["record"]["group_id"] == shard["group_id"]
                    )
                    for shard in (authority, source)
                ]
                assert all(len(roster) == 3 for roster in rosters), rosters
                assert set(rosters[0]).isdisjoint(rosters[1]), rosters
                survivors = tuple(
                    sorted(voter for roster in rosters for voter in roster[1:])
                )
            elif cluster.backend == "quepaxa":
                _assign_dag_work_owners(
                    cluster, session, table, snapshot, (authority, source), links
                )
        index = f"/tables/{table}/indexes/taxonomy"
        base = cluster.data_api_urls[0]
        if not create_with_index:
            added = session.post(
                f"{base}{index}", json=_generated_dag_index_config(), timeout=30
            )
            assert added.status_code == 201, (added.text, cluster.debug_logs())

        last_index_response = None

        def ready():
            nonlocal last_index_response
            response = session.get(f"{base}{index}", timeout=10)
            last_index_response = (response.status_code, response.text)
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            return ready_index_status(response.json(), until="queryable")

        assert wait_until(ready, timeout_s=120), (
            last_index_response,
            cluster.debug_logs(),
        )

        def write(key, value):
            def attempt():
                response = session.post(
                    f"{base}/tables/{table}/batch",
                    json={"inserts": {key: value}},
                    timeout=30,
                )
                if response.status_code == 503:
                    if response.text.strip() == "write unavailable":
                        return None
                    if response.headers.get("Content-Type", "").startswith(
                        "application/json"
                    ):
                        if response.json().get("code") == "graph_constraint_not_ready":
                            return None
                assert response.status_code in (201, 202), (
                    f"{response.text}\n{cluster.debug_logs()}"
                )
                return response

            result = wait_until(attempt, timeout_s=60)
            assert result is not None, cluster.debug_logs()
            assert result.json()["inserted"] == 1, result.text
            if result.status_code == 201:
                return
            assert result.json()["status"] == "committed_pending", result.text

            def visible_row():
                response = session.get(
                    f"{base}/tables/{table}/documents/{key}",
                    params={"consistency": "read_index"},
                    timeout=10,
                )
                if response.status_code in (404, 503):
                    return False
                assert response.status_code == 200, (
                    response.text,
                    cluster.debug_logs(),
                )
                row = response.json()
                return all(
                    row.get(field) == expected for field, expected in value.items()
                )

            assert wait_until(visible_row, timeout_s=90), cluster.debug_logs()

        def output(voter, state):
            response = session.get(
                f"{cluster.data_api_urls[voter]}/tables/{table}/documents/{fact}/artifacts/taxonomy",
                params={"detail": "raw"},
                timeout=10,
            )
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            manifest = response.json()
            if manifest.get("route_type") != "graph_publication_inspection":
                return None
            report = json.loads(manifest["manifest_json"])
            return report if report["output_status"] == state else None

        write(root, {"parents": leaf, "relations": []})
        write(leaf, {"relations": []})
        write(other, {"relations": []})
        write(fact, {"relations": [{"source": leaf, "target": root}]})
        rejected = wait_until(lambda: output(0, "missing"), timeout_s=120)
        assert rejected, cluster.debug_logs()
        assert rejected["latest_rejection"]["code"] == "graph_cycle", rejected

        write(fact, {"relations": [{"source": leaf, "target": other}]})
        assert wait_until(lambda: output(0, "repaired"), timeout_s=120), (
            cluster.debug_logs()
        )
        query = {
            "graph_queries": {
                "generated": {
                    "index": "taxonomy",
                    "traverse": {
                        "start": {"keys": [leaf]},
                        "edge_types": ["broader"],
                        "max_depth": 1,
                    },
                }
            },
            "limit": 10,
        }

        def visible(voter):
            response = session.post(
                f"{cluster.data_api_urls[voter]}/tables/{table}/query",
                json=query,
                timeout=10,
            )
            if response.status_code == 503:
                return False
            assert response.status_code == 200, (
                f"{response.text}\n{cluster.debug_logs()}"
            )
            graph = _graph_result(response.json(), "generated")
            return graph is not None and {
                node["key"] for node in graph.get("nodes", [])
            } == {other}

        assert wait_until(lambda: visible(0), timeout_s=90), cluster.debug_logs()
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        if disjoint:
            stopped = {
                node
                for voter, node in enumerate(cluster.data_node_ids)
                if voter not in survivors
            }
            catalog = cluster.metadata_snapshot_response(0, request_timeout_s=10)
            catalog.raise_for_status()
            advertised = {
                int(store["node_id"])
                for store in catalog.json()["stores"]
                if store["live"] and store["health_class"] == "healthy"
            }
            assert stopped <= advertised, (stopped, advertised)
        for voter in survivors:
            assert wait_until(lambda: visible(voter), timeout_s=90), (
                cluster.debug_logs()
            )

        if disjoint and create_with_index:
            # The traversal starts on the second shard. Check that a live
            # endpoint for that shard cannot serve the query after quorum loss.
            stopped_voter = cluster.data_procs[rosters[1][1]]
            stopped_voter.kill()
            stopped_voter.wait(timeout=10)
            response = session.post(
                f"{cluster.data_api_urls[rosters[0][1]]}/tables/{table}/query",
                json={**query, "execution": {"timeout_ms": 2000}},
                timeout=10,
            )
            assert response.status_code in (503, 504), (
                response.status_code,
                response.text,
            )


@both_replication_backends
def test_graph_endpoint_cleanup_drains_large_fan_in(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    table = "graph_cleanup_fan_in"
    hub = "hub"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            cluster,
            session,
            table,
            {
                "num_shards": 1,
                "indexes": {
                    "links": {"type": "graph", "edge_types": [{"name": "ref"}]}
                },
            },
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        _seed_cluster_docs_when_writable(cluster, session, table, {hub: {"version": 1}})
        # The planner limits a maintenance page to 256 effects.
        for start in range(0, 520, 40):
            documents = {
                f"source-{idx:04d}": {"_edges": {"links": {"ref": [{"target": hub}]}}}
                for idx in range(start, start + 40)
            }
            result = _seed_cluster_docs_when_writable(
                cluster, session, table, documents, sync_level="full_index"
            )
            assert result is not None and result["inserted"] == len(documents)

        def check_neighbors(expected, *, voter=0):
            keys = ["source-0000", "source-0260", "source-0519"]
            queries = {
                key: {
                    "index": "links",
                    "traverse": {
                        "start": {"keys": [key]},
                        "edge_types": ["ref"],
                        "max_depth": 1,
                    },
                }
                for key in keys
            }
            response = session.post(
                f"{cluster.data_api_urls[voter]}/tables/{table}/query",
                json={"graph_queries": queries, "limit": 10},
                timeout=10,
            )
            # The graph read can report a generic query failure while its
            # retirement queue is pending. Readiness still requires HTTP 200.
            if response.status_code == 503 or (
                not expected
                and response.status_code == 500
                and response.text == "query failed"
            ):
                return False
            assert response.status_code == 200, (
                response.status_code,
                response.text,
                cluster.debug_logs(),
            )
            results = response.json()["responses"][0].get("graph_results") or {}
            return all(
                key in results
                and {node["key"] for node in results[key].get("nodes", [])} == expected
                for key in keys
            )

        assert wait_until(lambda: check_neighbors({hub}), timeout_s=60)
        deleted = _batch_cluster_docs_when_writable(
            cluster, session, table, deletes=(hub,), sync_level="write"
        )
        assert deleted is not None and deleted["deleted"] == 1
        assert wait_until(lambda: check_neighbors(set()), timeout_s=60)
        _seed_cluster_docs_when_writable(cluster, session, table, {hub: {"version": 2}})
        assert wait_until(lambda: check_neighbors(set()), timeout_s=60)
        cluster.restart_cold_majority(metadata=False)
        for voter in (1, 2):
            assert wait_until(
                lambda: check_neighbors(set(), voter=voter), timeout_s=60
            ), cluster.debug_logs()


@pytest.mark.fresh_antfly_process
def test_stateful_dag_activation_reports_preexisting_cycle(dag_raft_api):
    _activate_over_cycle(dag_raft_api)


@pytest.mark.fresh_antfly_process
@pytest.mark.parametrize("restart", [False, True], ids=["live", "restart"])
def test_dag_activation_drains_a_prepared_follower(
    request, monkeypatch, tmp_path, restart
):
    """The new graph cannot certify its input before the older decision drains."""
    if os.getenv("ANTFLY_HOURLY_RETIREMENT") != "1" or os.getenv("ANTFLY_STATEFUL_URL"):
        pytest.skip("requires a test-owned process with delivery faults")
    marker = tmp_path / "hold-follower"
    monkeypatch.setenv("ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY", str(marker))
    api = request.getfixturevalue("dag_raft_api")
    assert api.uses_stateful_raft
    _activate_over_cycle(api, marker, restart=restart)


def _activate_over_cycle(api, marker=None, *, restart=False):
    table = f"dag_cycle_{time.time_ns()}"
    # Exercise both a vote over no graphs and a cold vote that must
    # preserve an existing graph while the new DAG waits for certification.
    links = {"type": "graph", "edge_types": [{"name": "parent", "field": "parents"}]}
    _create_stateful_table(
        api, table, num_shards=2, indexes={"links": links} if restart else None
    )
    rows = {
        "00-node": {"parents": "f0-node"},
        "f0-node": {"parents": "00-node"},
    }
    if marker is not None:
        log = api._server.data_log_path
        offset = log.stat().st_size
        marker.touch()
    try:
        if marker is None:
            _batch_write_stateful(api, table, inserts=rows)
        else:
            # One proposal. Whichever participant becomes coordinator, the
            # cycle is invisible until the other shard materializes its vote.
            receipt = api.batch_write(table, inserts=rows, sync_level="propose")
            assert receipt["status"] == "committed_pending", receipt
            assert receipt["revision_token"].startswith("rev3_")

            def intercepted():
                with log.open("rb") as stream:
                    stream.seek(offset)
                    return (
                        b"statement_test_delivery held=ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY"
                        in stream.read()
                    )

            assert wait_until(intercepted, timeout_s=20), "missing delivery fault"
        _create_index(
            api,
            table,
            "taxonomy",
            {
                "type": "graph",
                "edge_types": [
                    {"name": "broader", "field": "parents", "topology": "dag"}
                ],
            },
        )
        if restart:
            api._server.pause(crash=True)
            api.s.close()
    finally:
        if marker is not None:
            marker.unlink()
    if restart:
        api.resume_server()

    def failure():
        response = api._request("GET", f"/tables/{table}/indexes/taxonomy")
        if response.status_code in (404, 503):
            return None
        response.raise_for_status()
        status = response.json()["status"]
        if status["readiness_state"] == "failed":
            return status
        return None

    status = wait_until(failure, timeout_s=120, interval_s=0.5)
    assert status is not None
    assert not status["milestones"]["queryable"]["reached"]
    assert "graph_cycle" in status["error"]
    assert "00-node" not in status["error"]
    assert "f0-node" not in status["error"]
    listed = api._request("GET", f"/tables/{table}/indexes")
    listed.raise_for_status()
    taxonomy = next(
        index for index in listed.json() if index["config"]["name"] == "taxonomy"
    )
    assert taxonomy["status"]["milestones"] == status["milestones"]
    assert taxonomy["status"]["error"] == status["error"]
    if marker is not None:
        from test_hourly_statement import require_retirement

        _assert_prepared_graph_rows(
            api, table, receipt["revision_token"], rows, restart
        )
        require_retirement(api, 1)


def _assert_prepared_graph_rows(api, table, token, rows, with_links):
    from test_hourly_statement import statement_read_time

    query = {
        "query": {"match_all": {}},
        "fields": ["parents"],
        "profile": True,
        "consistency": {"mode": "at_least", "minimum_revision_token": token},
    }

    def check(expected):
        response = api._request("POST", f"/tables/{table}/query", query)
        response.raise_for_status()
        (page,) = response.json()["responses"]
        assert page["status"] == 200, response.text
        statement_read_time(page, 2, "at_least")
        hits = page["hits"]["hits"]
        assert len(hits) == len(expected)
        assert {hit["_id"]: hit["_source"] for hit in hits} == expected

    check(rows)
    if with_links:
        for key, node in rows.items():
            query["filter_query"] = {
                "reachable": {
                    "index": "links",
                    "start": {"keys": [key]},
                    "edge_types": ["parent"],
                    "direction": "out",
                    "max_depth": 1,
                }
            }
            target = node["parents"]
            check({target: rows[target]})


def test_stateful_incoming_traversals_preserve_path_enumeration(stateful_api):
    api = stateful_api
    table = f"graph_capability_{time.time_ns()}"
    _create_stateful_table(
        api,
        table,
        num_shards=2,
        indexes={
            "knowledge": {
                "type": "graph",
                "edge_types": [{"name": "link", "field": "links"}],
            }
        },
    )
    _batch_write_stateful(
        api,
        table,
        inserts={
            "root": {"links": ["a", "b"]},
            "a": {"links": ["target"]},
            "b": {"links": ["target"]},
            "target": {},
        },
        sync_level="full_index",
    )
    start = {"identities": [{"table": table, "key": "target"}]}
    response = api._request(
        "POST",
        f"/tables/{table}/query",
        {
            "graph_queries": {
                name: {
                    "index": "knowledge",
                    "traverse": {
                        "start": start,
                        "direction": "in",
                        "max_depth": 2,
                        "include_paths": True,
                        "deduplicate_nodes": deduplicate,
                    },
                }
                for name, deduplicate in (("incoming", True), ("incoming_paths", False))
            }
        },
    )
    assert response.status_code == 200, response.text
    results = response.json()["responses"][0]["graph_results"]
    assert [node["key"] for node in results["incoming"]["nodes"]].count("root") == 1
    roots = [
        node for node in results["incoming_paths"]["nodes"] if node["key"] == "root"
    ]
    assert len(roots) == 2, results
    assert len({json.dumps(node["path"], sort_keys=True) for node in roots}) == 2, roots


def _batch_write_stateful(api, table_name: str, **kwargs) -> dict:
    batch = wait_until(
        lambda: _try_batch_write(api, table_name, **kwargs),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert batch is not None
    return batch


def test_serverless_filtered_pagerank_uses_selected_topology(serverless_api):
    table = f"graph_metric_selected_{time.time_ns()}"
    serverless_api.ensure_table(table, created_at_ns=100)
    assert_created_index(
        serverless_api.create_index(
            table,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "metrics": {
                    "rank": {
                        "kind": "pagerank",
                        "max_iterations": 20,
                        "edge_filter": {"types": ["selected"]},
                    }
                },
            },
        ),
        "graph_idx",
        "graph",
    )
    config = serverless_api.get_index(table, "graph_idx")["config"]
    assert config["metrics"]["rank"]["edge_filter"] == {"types": ["selected"]}
    mutations = [
        upsert(
            source,
            json_doc(
                text=source,
                graph_edges=[{"target": target, "edge_type": "selected"}],
            ),
        )
        for source, target in [("a", "b"), ("b", "a")]
    ]
    mutations.extend(
        upsert(
            f"noise-{i}",
            json_doc(
                text="unrelated",
                graph_edges=[{"target": f"noise-{i}", "edge_type": "noise"}],
            ),
        )
        for i in range(128)
    )
    serverless_api.ingest_table(table, timestamp_ns=200, mutations=mutations)
    try:
        serverless_api.build_table(table)
    except requests.HTTPError as error:
        if error.response is None or error.response.status_code != 409:
            raise

    def published_scores():
        response = serverless_api.query_table(
            table,
            {"graph_metric": {"index": "graph_idx", "metric": "rank", "top_k": 10}},
        )
        results = response.get("responses", [])
        if not results:
            return None
        result = results[0].get("graph_metric_results", {}).get("rank", {})
        scores = result.get("scores", [])
        return scores if len(scores) == 2 else None

    scores = wait_until(published_scores, timeout_s=30.0, interval_s=0.1)
    assert scores is not None
    assert {row["node"] for row in scores} == {"a", "b"}
    for row in scores:
        assert row["score"] == pytest.approx(0.5, abs=1e-12)


def test_graph_neighbors_traverse_and_shortest_path(serverless_api):
    public_traverse_payload = {
        "graph_queries": {
            "traverse": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"keys": ["alice"]},
                    "edge_types": ["cites"],
                    "max_depth": 2,
                    "include_paths": True,
                },
            }
        },
        "limit": 10,
    }
    public_shortest_payload = {
        "graph_queries": {
            "shortest": {
                "index": "graph_idx",
                "shortest_path": {
                    "from": {"key": "alice"},
                    "to": {"key": "carol"},
                    "edge_types": ["cites"],
                    "max_depth": 4,
                },
            }
        },
        "limit": 10,
    }
    chained_payload = {
        "graph_queries": {
            "first_hop": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"keys": ["alice"]},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            },
            "second_hop": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"result_ref": "$graph_results.first_hop"},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            },
        },
        "limit": 10,
    }

    def public_neighbors_query() -> dict | None:
        try:
            result = serverless_api.query_table(
                "graph",
                {
                    "graph_queries": {
                        "neighbors": {
                            "index": "graph_idx",
                            "traverse": {
                                "start": {"keys": ["alice"]},
                                "edge_types": ["cites", "related"],
                                "max_depth": 1,
                            },
                        }
                    },
                    "limit": 10,
                },
            )
        except requests.HTTPError:
            return None
        graph_result = _graph_result(result, "neighbors")
        if graph_result is None or len(graph_result.get("nodes", [])) < 2:
            return None
        return result

    def neighbors_query() -> dict | None:
        try:
            neighbors = serverless_api.graph_neighbors(
                "graph",
                {
                    "doc_id": "alice",
                    "direction": "out",
                    "limit": 10,
                },
            )
        except requests.HTTPError:
            return None
        if neighbors["neighbor_count"] < 2:
            return None
        return neighbors

    serverless_api.ensure_table("graph", created_at_ns=200)
    serverless_api.ingest_table(
        "graph",
        timestamp_ns=300,
        mutations=[
            upsert(
                "alice",
                json_doc(
                    text="Alice",
                    graph_edges=[
                        {"target": "bob", "edge_type": "cites", "weight": 1.0},
                        {"target": "carol", "edge_type": "related", "weight": 0.5},
                    ],
                ),
            ),
            upsert(
                "bob",
                json_doc(
                    text="Bob",
                    graph_edges=[
                        {"target": "carol", "edge_type": "cites", "weight": 1.0}
                    ],
                ),
            ),
            upsert("carol", json_doc(text="Carol")),
        ],
    )
    try:
        serverless_api.build_table("graph")
    except requests.HTTPError:
        pass

    neighbors = wait_until(neighbors_query, timeout_s=10.0, interval_s=0.1)
    assert neighbors is not None
    neighbor_ids = {item["doc_id"] for item in neighbors["neighbors"]}
    assert {"bob", "carol"} <= neighbor_ids

    public_neighbors = wait_until(
        public_neighbors_query, timeout_s=10.0, interval_s=0.1
    )
    assert public_neighbors is not None
    public_neighbor_result = _graph_result(public_neighbors, "neighbors")
    assert public_neighbor_result is not None
    assert len(public_neighbor_result["nodes"]) == 2
    assert [node["key"] for node in public_neighbor_result["nodes"]] == ["bob", "carol"]

    traverse = serverless_api.graph_traverse(
        "graph",
        {
            "start_doc_id": "alice",
            "direction": "out",
            "max_depth": 2,
            "limit": 10,
            "include_start": True,
        },
    )
    traversed = {item["doc_id"] for item in traverse["nodes"]}
    assert {"alice", "bob", "carol"} <= traversed

    public_traverse_result = _wait_for_graph_result(
        serverless_api,
        "graph",
        public_traverse_payload,
        "traverse",
        lambda result: len(result.get("nodes", [])) >= 2,
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert public_traverse_result is not None
    assert len(public_traverse_result["nodes"]) == 2
    assert [node["key"] for node in public_traverse_result["nodes"]] == ["bob", "carol"]
    assert _graph_identity_keys(public_traverse_result["nodes"][1]["path"]) == [
        "alice",
        "bob",
        "carol",
    ]

    shortest = serverless_api.graph_shortest_path(
        "graph",
        {
            "start_doc_id": "alice",
            "end_doc_id": "carol",
            "direction": "out",
            "max_depth": 3,
        },
    )
    assert shortest["found"] is True
    assert shortest["node_path"][0] == "alice"
    assert shortest["node_path"][-1] == "carol"

    public_shortest_result = _wait_for_graph_result(
        serverless_api,
        "graph",
        public_shortest_payload,
        "shortest",
        lambda result: len(result.get("paths") or []) >= 1,
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert public_shortest_result is not None
    assert public_shortest_result["kind"] == "paths"
    assert len(public_shortest_result["paths"]) == 1
    assert "nodes" not in public_shortest_result
    assert public_shortest_result["stats"] == {"returned_items": 1}
    public_shortest_path = public_shortest_result["paths"][0]["path"]
    assert _graph_identity_keys(public_shortest_path["nodes"]) == [
        "alice",
        "bob",
        "carol",
    ]
    assert _graph_identity_keys(public_shortest_path["nodes"][-1:]) == ["carol"]

    chained = wait_until(
        lambda: (
            result
            if (result := _try_query_table(serverless_api, "graph", chained_payload))
            is not None
            and (first_hop_result := _graph_result(result, "first_hop")) is not None
            and (second_hop_result := _graph_result(result, "second_hop")) is not None
            and [node["key"] for node in first_hop_result["nodes"]] == ["bob"]
            and [node["key"] for node in second_hop_result["nodes"]] == ["carol"]
            else None
        ),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert chained is not None
    first_hop_result = _graph_result(chained, "first_hop")
    second_hop_result = _graph_result(chained, "second_hop")
    assert first_hop_result is not None
    assert second_hop_result is not None
    assert [node["key"] for node in first_hop_result["nodes"]] == ["bob"]
    assert [node["key"] for node in second_hop_result["nodes"]] == ["carol"]

    from_search = serverless_api.query_table(
        "graph",
        {
            "full_text_search": {"query": "Alice"},
            "graph_queries": {
                "neighbors_from_search": {
                    "index": "graph_idx",
                    "traverse": {
                        "start": {"result_ref": "$query_results", "limit": 1},
                        "edge_types": ["cites", "related"],
                        "max_depth": 1,
                    },
                }
            },
            "limit": 10,
        },
    )
    from_search_result = _graph_result(from_search, "neighbors_from_search")
    assert from_search_result is not None
    assert query_hits_total_value(from_search["responses"][0]["hits"]) >= 1
    assert [node["key"] for node in from_search_result["nodes"]] == ["bob", "carol"]

    from_fused = wait_until(
        lambda: serverless_api.query_table(
            "graph",
            {
                "full_text_search": {"query": "Alice"},
                "graph_queries": {
                    "neighbors_from_fused": {
                        "index": "graph_idx",
                        "traverse": {
                            "start": {"result_ref": "$query_results", "limit": 1},
                            "edge_types": ["cites", "related"],
                            "max_depth": 1,
                        },
                    }
                },
                "limit": 10,
            },
        ),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert from_fused is not None
    from_fused_result = _graph_result(from_fused, "neighbors_from_fused")
    assert from_fused_result is not None
    assert [node["key"] for node in from_fused_result["nodes"]] == ["bob", "carol"]


@pytest.mark.fresh_antfly_process
@pytest.mark.parametrize("kind", ["degree", "pagerank"])
@pytest.mark.parametrize("refresh", ["background", "manual"])
def test_stateful_graph_metrics_publish_without_maintenance_configuration(
    stateful_api, kind, refresh
):
    table = f"graph_metric_default_{kind}_{refresh}_{time.time_ns()}"
    stateful_api.create_table(table)
    _create_index(
        stateful_api,
        table,
        "graph_idx",
        {
            "type": "graph",
            "metrics": {
                "rank": {"kind": kind, "refresh": refresh, "max_iterations": 4}
            },
        },
    )
    if refresh == "background":

        def empty_published():
            response = stateful_api._request(
                "POST",
                f"/tables/{table}/query",
                {"limit": 0, "graph_metric": {"index": "graph_idx", "metric": "rank"}},
            )
            if response.status_code == 503:
                return False
            result = stateful_api._check(response)["responses"][0][
                "graph_metric_results"
            ]["rank"]
            assert result["scores"] == []
            assert result["status"]["published_generation"] == 0
            return result["status"]["state"] == "fresh"

        assert wait_until(empty_published, timeout_s=30.0, interval_s=0.1)

    stateful_api.batch_write(
        table,
        inserts={
            "a": {"name": "a", "_edges": {"graph_idx": {"cites": [{"target": "b"}]}}},
            "b": {"name": "b", "_edges": {"graph_idx": {"cites": [{"target": "a"}]}}},
        },
        sync_level="full_index",
    )
    action_path = f"/tables/{table}/indexes/graph_idx/graph-metrics/rank"
    if refresh == "manual":
        not_ready = stateful_api._request(
            "POST",
            f"/tables/{table}/query",
            {"limit": 0, "graph_metric": {"index": "graph_idx", "metric": "rank"}},
        )
        assert not_ready.status_code == 503, (
            f"{not_ready.text}\n{stateful_api.debug_logs()}"
        )
        assert not_ready.json()["code"] == "metric_not_ready"
        assert not_ready.json()["retryable"] is True
        stateful_api.post(f"{action_path}:refresh", {})

    observed = {}

    def published(after_publication=0):
        response = stateful_api._request(
            "POST",
            f"/tables/{table}/query",
            {
                "limit": 0,
                "graph_metric": {"index": "graph_idx", "metric": "rank", "top_k": 10},
            },
        )
        observed["query"] = response.text
        # Publication is asynchronous; the first generation may not exist yet.
        if response.status_code in (404, 409, 503):
            return None
        assert response.status_code < 400, (
            f"{response.status_code}: {response.text}\n{stateful_api.debug_logs()}"
        )
        result = stateful_api._check(response)["responses"][0]["graph_metric_results"][
            "rank"
        ]
        publication = result["status"]["last_event"]
        # Reads can see verified scores while the build is still cleaning up.
        # Wait for completion before testing a distinct forced rebuild; an
        # action during an active build is intentionally coalesced with it.
        if (
            result["status"]["state"] != "fresh"
            or publication["kind"] != "publish"
            or publication["sequence"] <= after_publication
        ):
            return None
        return result if len(result["scores"]) == 2 else None

    result = wait_until(published, timeout_s=30.0, interval_s=0.1)
    assert result is not None, (
        f"{observed}\n"
        f"{stateful_api.get(f'/tables/{table}/indexes/graph_idx')}\n"
        f"{stateful_api.debug_logs()}"
    )
    assert {row["node"] for row in result["scores"]} == {"a", "b"}
    expected_score = 2.0 if kind == "degree" else 0.5
    for row in result["scores"]:
        assert row["score"] == pytest.approx(expected_score, abs=1e-6)

    def live_runtime(previous_owner=0):
        value = stateful_api.get(f"/tables/{table}/indexes/graph_idx")["status"].get(
            "graph_metric_runtime", {}
        )
        # Persisted scores can be queried before the asynchronously opened
        # writer has published its runtime snapshot, especially after restart.
        return (
            value if value.get("owner_id_hash", 0) not in (0, previous_owner) else None
        )

    runtime = wait_until(live_runtime, timeout_s=30.0, interval_s=0.1)
    assert runtime is not None, stateful_api.debug_logs()
    assert runtime["enabled"] is True
    assert runtime["role"] == "combined"
    assert runtime["owner_id_hash"] != 0

    publication = result["status"]["last_event"]["sequence"]
    stateful_api.post(f"{action_path}:rebuild", {})
    rebuilt = wait_until(lambda: published(publication), timeout_s=30.0, interval_s=0.1)
    assert rebuilt is not None, (
        f"{observed}\n"
        f"{stateful_api.get(f'/tables/{table}/indexes/graph_idx')}\n"
        f"{stateful_api.debug_logs()}"
    )
    reranked = stateful_api.query_table(
        table,
        {
            "limit": 10,
            "graph_metric_rerank": {"index": "graph_idx", "metric": "rank"},
        },
    )
    assert query_hits_total_value(reranked["responses"][0]["hits"]) == 2

    if stateful_api.supports_restart:
        stateful_api.restart_server()
        persisted = wait_until(published, timeout_s=30.0, interval_s=0.1)
        assert persisted is not None, stateful_api.debug_logs()
        reopened_runtime = wait_until(
            lambda: live_runtime(runtime["owner_id_hash"]),
            timeout_s=30.0,
            interval_s=0.1,
        )
        assert reopened_runtime is not None, stateful_api.debug_logs()
        assert reopened_runtime["owner_id_hash"] != runtime["owner_id_hash"]
        publication = persisted["status"]["last_event"]["sequence"]
        stateful_api.post(f"{action_path}:rebuild", {})
        assert (
            wait_until(lambda: published(publication), timeout_s=30.0, interval_s=0.1)
            is not None
        )


def test_stateful_graph_neighbors_traverse_and_shortest_path(backup_api):
    table_name = f"graph_stateful_{time.time_ns()}"
    neighbors_payload = {
        "graph_queries": {
            "neighbors": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"keys": ["doc-a"]},
                    "edge_types": ["cites", "related"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }
    traverse_payload = {
        "graph_queries": {
            "traverse": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"keys": ["doc-a"]},
                    "edge_types": ["cites"],
                    "max_depth": 2,
                    "include_paths": True,
                },
            }
        },
        "limit": 10,
    }
    shortest_payload = {
        "graph_queries": {
            "shortest": {
                "index": "graph_idx",
                "shortest_path": {
                    "from": {"key": "doc-a"},
                    "to": {"key": "doc-c"},
                    "edge_types": ["cites"],
                    "max_depth": 4,
                },
            }
        },
        "limit": 10,
    }
    chained_payload = {
        "graph_queries": {
            "first_hop": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"keys": ["doc-a"]},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            },
            "second_hop": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"result_ref": "$graph_results.first_hop"},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            },
        },
        "limit": 10,
    }
    from_search_payload = {
        "full_text_search": {"query": "title:alpha"},
        "graph_queries": {
            "neighbors_from_search": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"result_ref": "$query_results", "limit": 1},
                    "edge_types": ["cites", "related"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }
    from_fused_payload = {
        "full_text_search": {"query": "title:alpha"},
        "graph_queries": {
            "neighbors_from_fused": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"result_ref": "$query_results", "limit": 1},
                    "edge_types": ["cites", "related"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }

    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [
                    {"name": "cites"},
                    {"name": "related"},
                ],
            },
        ),
        "graph_idx",
        "graph",
    )

    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "doc-a": {
                "title": "alpha",
                "_edges": {
                    "graph_idx": {
                        "cites": [{"target": "doc-b", "weight": 1.5}],
                        "related": [{"target": "doc-c", "weight": 0.5}],
                    }
                },
            },
            "doc-b": {
                "title": "beta",
                "_edges": {
                    "graph_idx": {
                        "cites": [{"target": "doc-c", "weight": 2.0}],
                    }
                },
            },
            "doc-c": {
                "title": "gamma",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 3

    neighbor_result = _wait_for_graph_result(
        backup_api,
        table_name,
        neighbors_payload,
        "neighbors",
        lambda result: len(result.get("nodes", [])) >= 2,
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert neighbor_result is not None
    assert len(neighbor_result["nodes"]) == 2
    assert [node["key"] for node in neighbor_result["nodes"]] == ["doc-b", "doc-c"]

    traverse_result = _wait_for_graph_result(
        backup_api,
        table_name,
        traverse_payload,
        "traverse",
        lambda result: len(result.get("nodes", [])) >= 2,
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert traverse_result is not None
    assert len(traverse_result["nodes"]) == 2
    assert [node["key"] for node in traverse_result["nodes"]] == ["doc-b", "doc-c"]
    assert traverse_result["nodes"][1]["depth"] == 2
    assert _graph_identity_keys(traverse_result["nodes"][1]["path"]) == [
        "doc-a",
        "doc-b",
        "doc-c",
    ]

    shortest_result = _wait_for_graph_result(
        backup_api,
        table_name,
        shortest_payload,
        "shortest",
        lambda result: len(result.get("paths") or []) >= 1,
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert shortest_result is not None
    assert shortest_result["kind"] == "paths"
    assert len(shortest_result["paths"]) == 1
    assert "nodes" not in shortest_result
    assert shortest_result["stats"] == {"returned_items": 1}
    shortest_path = shortest_result["paths"][0]["path"]
    assert _graph_identity_keys(shortest_path["nodes"]) == [
        "doc-a",
        "doc-b",
        "doc-c",
    ]
    assert _graph_identity_keys(shortest_path["nodes"][-1:]) == ["doc-c"]
    assert shortest_path["length"] == 2

    chained = wait_until(
        lambda: (
            result
            if (result := _try_query_table(backup_api, table_name, chained_payload))
            is not None
            and (first_hop_result := _graph_result(result, "first_hop")) is not None
            and (second_hop_result := _graph_result(result, "second_hop")) is not None
            and [node["key"] for node in first_hop_result["nodes"]] == ["doc-b"]
            and [node["key"] for node in second_hop_result["nodes"]] == ["doc-c"]
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert chained is not None
    first_hop_result = _graph_result(chained, "first_hop")
    second_hop_result = _graph_result(chained, "second_hop")
    assert first_hop_result is not None
    assert second_hop_result is not None
    assert [node["key"] for node in first_hop_result["nodes"]] == ["doc-b"]
    assert [node["key"] for node in second_hop_result["nodes"]] == ["doc-c"]

    from_search_result = _wait_for_graph_result(
        backup_api,
        table_name,
        from_search_payload,
        "neighbors_from_search",
        lambda result: (
            [node["key"] for node in result.get("nodes", [])] == ["doc-b", "doc-c"]
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert from_search_result is not None
    assert [node["key"] for node in from_search_result["nodes"]] == ["doc-b", "doc-c"]

    from_fused_result = _wait_for_graph_result(
        backup_api,
        table_name,
        from_fused_payload,
        "neighbors_from_fused",
        lambda result: (
            [node["key"] for node in result.get("nodes", [])] == ["doc-b", "doc-c"]
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert from_fused_result is not None
    assert [node["key"] for node in from_fused_result["nodes"]] == ["doc-b", "doc-c"]


def test_serverless_graph_pattern_two_hop_and_documents(serverless_api):
    table_name = f"graph_pattern_serverless_{time.time_ns()}"

    serverless_api.ensure_table(table_name, created_at_ns=200)
    serverless_api.ingest_table(
        table_name,
        timestamp_ns=300,
        mutations=[
            upsert(
                "doc-a",
                json_doc(
                    title="alpha",
                    graph_edges=[
                        {"target": "doc-b", "edge_type": "cites", "weight": 1.0}
                    ],
                ),
            ),
            upsert(
                "doc-b",
                json_doc(
                    title="beta",
                    graph_edges=[
                        {"target": "doc-c", "edge_type": "cites", "weight": 1.0}
                    ],
                ),
            ),
            upsert("doc-c", json_doc(title="gamma")),
        ],
    )
    try:
        serverless_api.build_table(table_name)
    except requests.HTTPError:
        pass

    two_hop_match = {
        "anchor": "a",
        "nodes": {
            "a": {"filter": {"ids": ["doc-a"]}},
            "b": {"filter": {"term": "beta", "path": "/title"}},
            "c": {"filter": {"prefix": "ga", "path": "/title"}},
        },
        "edges": [
            {"from": "a", "to": "b", "types": ["cites"]},
            {"from": "b", "to": "c", "types": ["cites"]},
        ],
    }
    query_payload = {
        "graph_queries": {
            "two_hop": {
                "index": "graph_idx",
                "match": two_hop_match,
                "return": {"bindings": ["a", "b", "c"], "limit": 10},
            },
            "two_hop_count": {
                "index": "graph_idx",
                "match": two_hop_match,
                "return": {"aggregates": {"rows": {"count": "*"}}},
            },
        },
        "limit": 10,
    }

    graph_result = wait_until(
        lambda: _two_hop_documents_ready(serverless_api, table_name, query_payload),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert graph_result is not None
    row = graph_result["rows"][0]
    assert row["a"]["key"] == "doc-a"
    assert row["b"]["key"] == "doc-b"
    assert row["c"]["key"] == "doc-c"
    count_result = _query_graph_result(
        serverless_api, table_name, query_payload, "two_hop_count"
    )
    assert count_result is not None
    assert count_result["aggregates"]["rows"] == {"value": "1", "exact": True}

    # Exercise both the root and intermediate admission filters on the same path.
    for alias in ("a", "b"):
        nodes = {
            **two_hop_match["nodes"],
            alias: {"filter": {"term": "denied", "path": "/title"}},
        }
        query = {
            "graph_queries": {
                "restricted": {
                    "index": "graph_idx",
                    "match": {**two_hop_match, "nodes": nodes},
                    "return": {"bindings": ["a", "b", "c"], "limit": 10},
                }
            }
        }
        restricted = _query_graph_result(
            serverless_api, table_name, query, "restricted"
        )
        assert restricted is not None
        assert restricted.get("rows", []) == []


def test_serverless_graph_pattern_optional_inequality_and_antijoin(serverless_api):
    """Cover storage-specific serverless integration for the hardest MATCH shapes."""
    table_name = f"graph_pattern_joins_serverless_{time.time_ns()}"

    def doc(doc_type: str, edges: list[dict] | None = None) -> dict[str, object]:
        fields = {"type": doc_type}
        if edges:
            fields["graph_edges"] = edges
        return json_doc(**fields)

    def edge(target: str, edge_type: str) -> dict:
        return {"target": target, "edge_type": edge_type, "weight": 1.0}

    serverless_api.ensure_table(table_name, created_at_ns=200)
    serverless_api.ingest_table(
        table_name,
        timestamp_ns=300,
        mutations=[
            upsert("tag-left", doc("Tag")),
            upsert("tag-right", doc("Tag")),
            upsert("message-q5", doc("Message", [edge("tag-left", "HAS_TAG")])),
            upsert(
                "comment-q5",
                doc(
                    "Comment",
                    [edge("message-q5", "REPLY_OF"), edge("tag-right", "HAS_TAG")],
                ),
            ),
            upsert(
                "comment-q8-blocked",
                doc(
                    "Comment",
                    [
                        edge("message-q5", "REPLY_OF"),
                        edge("tag-left", "HAS_TAG"),
                        edge("tag-right", "HAS_TAG"),
                    ],
                ),
            ),
            upsert("tag-q7", doc("Tag")),
            upsert("creator", doc("Person")),
            upsert("liker", doc("Person", [edge("message-optional", "LIKES")])),
            upsert(
                "message-optional",
                doc(
                    "Message",
                    [edge("tag-q7", "HAS_TAG"), edge("creator", "HAS_CREATOR")],
                ),
            ),
            upsert(
                "message-no-optional",
                doc(
                    "Message",
                    [edge("tag-q7", "HAS_TAG"), edge("creator", "HAS_CREATOR")],
                ),
            ),
            upsert(
                "comment-optional",
                doc("Comment", [edge("message-optional", "REPLY_OF")]),
            ),
            upsert("person-1", doc("Person", [edge("person-2", "KNOWS")])),
            upsert("person-2", doc("Person", [edge("person-3", "KNOWS")])),
            upsert("person-3", doc("Person", [edge("interest-tag", "HAS_INTEREST")])),
            upsert("interest-tag", doc("Tag")),
        ],
    )
    try:
        serverless_api.build_table(table_name)
    except requests.HTTPError:
        pass

    def node(doc_type: str) -> dict:
        return {"filter": {"term": doc_type, "path": "/type"}}

    def neq(left: str, right: str) -> dict:
        return {"not_equal": {"left": {"alias": left}, "right": {"alias": right}}}

    def count_query(nodes: dict, edges: list, *, where=None, optional=None) -> dict:
        match = {"anchor": next(iter(nodes)), "nodes": nodes, "edges": edges}
        if where is not None:
            match["where"] = where
        if optional is not None:
            match["optional"] = optional
        return {
            "index": "graph_idx",
            "match": match,
            "return": {"aggregates": {"count": {"count": "*"}}},
        }

    q5_nodes = {
        "tag1": node("Tag"),
        "message": node("Message"),
        "comment": node("Comment"),
        "tag2": node("Tag"),
    }
    q5_edges = [
        {"from": "message", "to": "tag1", "types": ["HAS_TAG"]},
        {"from": "comment", "to": "message", "types": ["REPLY_OF"]},
        {"from": "comment", "to": "tag2", "types": ["HAS_TAG"]},
    ]
    q9_nodes = {
        "person1": node("Person"),
        "person2": node("Person"),
        "person3": node("Person"),
        "tag": node("Tag"),
    }
    q9_edges = [
        {"from": "person1", "to": "person2", "direction": "both", "types": ["KNOWS"]},
        {"from": "person2", "to": "person3", "direction": "both", "types": ["KNOWS"]},
        {"from": "person3", "to": "tag", "types": ["HAS_INTEREST"]},
    ]
    queries = {
        "q5_inequality": count_query(q5_nodes, q5_edges, where=neq("tag1", "tag2")),
        "q7_optional": count_query(
            {"tag": node("Tag"), "message": node("Message"), "creator": node("Person")},
            [
                {"from": "message", "to": "tag", "types": ["HAS_TAG"]},
                {"from": "message", "to": "creator", "types": ["HAS_CREATOR"]},
            ],
            optional=[
                {
                    "nodes": {"liker": node("Person")},
                    "edges": [{"from": "liker", "to": "message", "types": ["LIKES"]}],
                },
                {
                    "nodes": {"reply": node("Comment")},
                    "edges": [
                        {"from": "reply", "to": "message", "types": ["REPLY_OF"]}
                    ],
                },
            ],
        ),
        "q8_antijoin": count_query(
            q5_nodes,
            q5_edges,
            where={
                "and": [
                    {
                        "not_exists": {
                            "edges": [
                                {"from": "comment", "to": "tag1", "types": ["HAS_TAG"]}
                            ]
                        }
                    },
                    neq("tag1", "tag2"),
                ]
            },
        ),
        "q9_antijoin": count_query(
            q9_nodes,
            q9_edges,
            where={
                "and": [
                    {
                        "not_exists": {
                            "edges": [
                                {
                                    "from": "person1",
                                    "to": "person3",
                                    "direction": "both",
                                    "types": ["KNOWS"],
                                }
                            ]
                        }
                    },
                    neq("person1", "person3"),
                ]
            },
        ),
    }
    expected = {
        "q5_inequality": "2",
        "q7_optional": "2",
        "q8_antijoin": "1",
        "q9_antijoin": "1",
    }
    payload = {"graph_queries": queries, "limit": 10}

    def exact_counts() -> dict | None:
        response = serverless_api.query_table(table_name, payload)
        results = response.get("responses", [{}])[0].get("graph_results", {})
        actual = {
            name: result.get("aggregates", {}).get("count")
            for name, result in results.items()
        }
        if all(
            actual.get(name) == {"value": count, "exact": True}
            for name, count in expected.items()
        ):
            return actual
        return None

    counts = wait_until(exact_counts, timeout_s=30.0, interval_s=0.25)
    assert counts == {
        name: {"value": count, "exact": True} for name, count in expected.items()
    }


def test_multi_batch_graph_push_preserves_boundary_error_and_existing_edges(backup_api):
    table_name = f"graph_transform_boundary_{time.time_ns()}"
    _create_stateful_table(backup_api, table_name, num_shards=1)
    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [{"name": "knows"}],
            },
        ),
        "graph_idx",
        "graph",
    )
    seeded = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "doc-a": {
                "title": "alpha",
                "_edges": {
                    "graph_idx": {"knows": [{"target": "doc-b", "weight": 1.0}]}
                },
            },
            "doc-b": {"title": "beta"},
            "doc-c": {"title": "gamma"},
        },
        sync_level="full_index",
    )
    assert seeded["inserted"] == 3

    # A malformed edge must reject the entire batch, including the valid
    # title update that precedes it. A valid push on this route can commit.
    batch = {
        "tables": {
            table_name: {
                "transforms": [
                    {
                        "key": "doc-a",
                        "operations": [
                            {
                                "op": "$set",
                                "path": "title",
                                "value": "must-not-commit",
                            },
                            {
                                "op": "$push",
                                "path": "$._edges.graph_idx.knows",
                                "value": {"weight": 2.0},
                            },
                        ],
                    }
                ],
                "sync_level": "full_index",
            }
        },
        "sync_level": "full_index",
    }
    response = backup_api._request("POST", "/batch", batch)
    assert response.status_code == 400, response.text
    assert backup_api.lookup_key(table_name, "doc-a")["title"] == "alpha"

    neighbors_payload = {
        "graph_queries": {
            "neighbors": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"keys": ["doc-a"]},
                    "edge_types": ["knows"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }
    neighbor_result = _wait_for_graph_result(
        backup_api,
        table_name,
        neighbors_payload,
        "neighbors",
        lambda result: len(result.get("nodes", [])) == 1,
    )
    assert neighbor_result is not None
    assert [node["key"] for node in neighbor_result["nodes"]] == ["doc-b"]

    operations = batch["tables"][table_name]["transforms"][0]["operations"]
    operations[0]["value"] = "updated"
    operations[1]["value"]["target"] = "doc-c"
    committed = backup_api._request("POST", "/batch", batch)
    assert committed.status_code == 201, committed.text
    assert backup_api.lookup_key(table_name, "doc-a")["title"] == "updated"
    updated = _wait_for_graph_result(
        backup_api,
        table_name,
        neighbors_payload,
        "neighbors",
        lambda result: len(result.get("nodes", [])) == 2,
    )
    assert updated is not None
    assert {node["key"] for node in updated["nodes"]} == {"doc-b", "doc-c"}


def test_stateful_graph_field_edges_extract_and_update(backup_api):
    table_name = f"graph_field_edges_{time.time_ns()}"

    parent_query_payload = {
        "graph_queries": {
            "parent": {
                "index": "hierarchy",
                "match": {
                    "anchor": "child",
                    "nodes": {
                        "child": {"filter": {"ids": ["child"]}},
                        "parent": {},
                    },
                    "edges": [{"from": "child", "to": "parent", "types": ["child_of"]}],
                },
                "return": {"bindings": ["parent"], "limit": 10},
            }
        },
        "limit": 10,
    }

    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "hierarchy",
            {
                "name": "hierarchy",
                "type": "graph",
                "edge_types": [
                    {
                        "name": "child_of",
                        "field": "parent_id",
                        "topology": "tree",
                    }
                ],
            },
        ),
        "hierarchy",
        "graph",
    )

    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "root-a": {"title": "Root A"},
            "root-b": {"title": "Root B"},
            "child": {"title": "Child", "parent_id": "root-a"},
            "grandchild": {"title": "Grandchild", "parent_id": "child"},
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 4

    parent_result = wait_until(
        lambda: (
            result
            if (
                result := _query_graph_result(
                    backup_api, table_name, parent_query_payload, "parent"
                )
            )
            and result.get("rows")
            else None
        ),
        timeout_s=120.0,
        interval_s=0.25,
    )
    assert parent_result is not None
    assert len(parent_result["rows"]) == 1
    assert parent_result["rows"][0]["parent"]["key"] == "root-a"

    traverse = backup_api.query_table(
        table_name,
        {
            "graph_queries": {
                "traverse": {
                    "index": "hierarchy",
                    "traverse": {
                        "start": {"keys": ["grandchild"]},
                        "edge_types": ["child_of"],
                        "max_depth": 2,
                        "include_paths": True,
                    },
                }
            },
            "limit": 10,
        },
    )
    traverse_result = _graph_result(traverse, "traverse")
    assert traverse_result is not None
    assert len(traverse_result["nodes"]) == 2
    assert [node["key"] for node in traverse_result["nodes"]] == ["child", "root-a"]
    assert _graph_identity_keys(traverse_result["nodes"][1]["path"]) == [
        "grandchild",
        "child",
        "root-a",
    ]

    update = backup_api.batch_write(
        table_name,
        inserts={
            "child": {"title": "Child", "parent_id": "root-b"},
        },
        sync_level="full_index",
    )
    assert update["inserted"] == 1

    updated_parent_result = wait_until(
        lambda: (
            result
            if (
                result := _query_graph_result(
                    backup_api, table_name, parent_query_payload, "parent"
                )
            )
            and result.get("rows")
            and result["rows"][0]["parent"]["key"] == "root-b"
            else None
        ),
        timeout_s=120.0,
        interval_s=0.25,
    )
    assert updated_parent_result is not None
    assert len(updated_parent_result["rows"]) == 1
    assert updated_parent_result["rows"][0]["parent"]["key"] == "root-b"


def test_stateful_graph_pattern_two_hop_and_documents(backup_api):
    table_name = f"graph_pattern_two_hop_{time.time_ns()}"

    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [{"name": "knows"}],
            },
        ),
        "graph_idx",
        "graph",
    )

    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "doc-a": {
                "title": "alpha",
                "_edges": {
                    "graph_idx": {"knows": [{"target": "doc-b", "weight": 1.0}]}
                },
            },
            "doc-b": {
                "title": "beta",
                "_edges": {
                    "graph_idx": {"knows": [{"target": "doc-c", "weight": 1.0}]}
                },
            },
            "doc-c": {"title": "gamma"},
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 3

    query_payload = {
        "graph_queries": {
            "two_hop": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {
                        "a": {"filter": {"ids": ["doc-a"]}},
                        "b": {},
                        "c": {},
                    },
                    "edges": [
                        {"from": "a", "to": "b", "types": ["knows"]},
                        {"from": "b", "to": "c", "types": ["knows"]},
                    ],
                },
                "return": {"bindings": ["a", "b", "c"], "limit": 10},
            }
        },
        "limit": 10,
    }
    graph_result = wait_until(
        lambda: _two_hop_documents_ready(backup_api, table_name, query_payload),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert graph_result is not None
    row = graph_result["rows"][0]
    assert row["a"]["key"] == "doc-a"
    assert row["b"]["key"] == "doc-b"
    assert row["c"]["key"] == "doc-c"


def test_stateful_graph_pattern_variable_length_and_cycle(backup_api):
    table_name = f"graph_pattern_cycle_{time.time_ns()}"

    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [{"name": "knows"}],
            },
        ),
        "graph_idx",
        "graph",
    )

    batch = backup_api.batch_write(
        table_name,
        inserts={
            "doc-a": {
                "title": "alpha",
                "_edges": {
                    "graph_idx": {"knows": [{"target": "doc-b", "weight": 1.0}]}
                },
            },
            "doc-b": {
                "title": "beta",
                "_edges": {
                    "graph_idx": {"knows": [{"target": "doc-c", "weight": 1.0}]}
                },
            },
            "doc-c": {
                "title": "gamma",
                "_edges": {
                    "graph_idx": {"knows": [{"target": "doc-a", "weight": 1.0}]}
                },
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 3

    query_payload = {
        "graph_queries": {
            "var_length": {
                "index": "graph_idx",
                "match": {
                    "anchor": "start",
                    "nodes": {
                        "start": {"filter": {"ids": ["doc-a"]}},
                        "end": {},
                    },
                    "edges": [
                        {
                            "from": "start",
                            "to": "end",
                            "types": ["knows"],
                            "min_hops": 1,
                            "max_hops": 2,
                        }
                    ],
                },
                "return": {"bindings": ["end"], "limit": 10},
            },
            "cycle": {
                "index": "graph_idx",
                "match": {
                    "anchor": "x",
                    "nodes": {"x": {"filter": {"ids": ["doc-a"]}}},
                    "edges": [
                        {
                            "from": "x",
                            "to": "x",
                            "types": ["knows"],
                            "min_hops": 1,
                            "max_hops": 3,
                        }
                    ],
                },
                "return": {"bindings": ["x"], "limit": 10},
            },
        },
        "limit": 10,
    }
    var_length = wait_until(
        lambda: (
            result
            if (
                result := _query_graph_result(
                    backup_api, table_name, query_payload, "var_length"
                )
            )
            is not None
            and len(result.get("rows", [])) >= 2
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert var_length is not None
    assert {row["end"]["key"] for row in var_length["rows"]} >= {"doc-b", "doc-c"}
    assert all(list(row.keys()) == ["end"] for row in var_length["rows"])

    cycle = _query_graph_result(backup_api, table_name, query_payload, "cycle")
    assert cycle is not None
    assert cycle["rows"][0]["x"]["key"] == "doc-a"


def test_stateful_graph_pattern_diamond_and_edge_type_filter(backup_api):
    table_name = f"graph_pattern_diamond_{time.time_ns()}"

    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [{"name": "knows"}, {"name": "follows"}],
            },
        ),
        "graph_idx",
        "graph",
    )

    batch = wait_until(
        lambda: (
            _batch
            if (
                _batch := _try_batch_write(
                    backup_api,
                    table_name,
                    inserts={
                        "doc-a": {
                            "title": "alpha",
                            "_edges": {
                                "graph_idx": {
                                    "knows": [
                                        {"target": "doc-b", "weight": 1.0},
                                        {"target": "doc-c", "weight": 1.0},
                                    ]
                                }
                            },
                        },
                        "doc-b": {
                            "title": "beta",
                            "_edges": {
                                "graph_idx": {
                                    "knows": [{"target": "doc-d", "weight": 1.0}]
                                }
                            },
                        },
                        "doc-c": {
                            "title": "gamma",
                            "_edges": {
                                "graph_idx": {
                                    "knows": [{"target": "doc-d", "weight": 1.0}]
                                }
                            },
                        },
                        "doc-d": {"title": "delta"},
                        "doc-x": {
                            "title": "extra",
                            "_edges": {
                                "graph_idx": {
                                    "follows": [{"target": "doc-d", "weight": 1.0}]
                                }
                            },
                        },
                    },
                    sync_level="full_index",
                )
            )
            is not None
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert batch is not None
    assert batch["inserted"] == 5

    query_payload = {
        "graph_queries": {
            "diamond": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {
                        "a": {"filter": {"ids": ["doc-a"]}},
                        "middle": {},
                        "d": {},
                    },
                    "edges": [
                        {"from": "a", "to": "middle", "types": ["knows"]},
                        {"from": "middle", "to": "d", "types": ["knows"]},
                    ],
                },
                "return": {"bindings": ["middle", "d"], "limit": 10},
            },
            "edge_filter": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {
                        "a": {"filter": {"ids": ["doc-a"]}},
                        "b": {},
                        "c": {},
                    },
                    "edges": [
                        {"from": "a", "to": "b", "types": ["knows"]},
                        {"from": "b", "to": "c", "types": ["follows"]},
                    ],
                },
                "return": {"bindings": ["a", "b", "c"], "limit": 10},
            },
        },
        "limit": 10,
    }
    diamond = wait_until(
        lambda: (
            result
            if (
                result := _query_graph_result(
                    backup_api, table_name, query_payload, "diamond"
                )
            )
            is not None
            and len(result.get("rows", [])) >= 2
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert diamond is not None
    middles = {row["middle"]["key"] for row in diamond["rows"]}
    assert middles >= {"doc-b", "doc-c"}
    assert all(row["d"]["key"] == "doc-d" for row in diamond["rows"])

    edge_filter = _query_graph_result(
        backup_api, table_name, query_payload, "edge_filter"
    )
    assert edge_filter is not None
    assert edge_filter.get("rows") in (None, [])


def test_stateful_graph_conjunctive_optional_negative_and_aggregates(backup_api):
    table_name = f"graph_pattern_relational_{time.time_ns()}"
    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name
    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [
                    {"name": "knows"},
                    {"name": "likes"},
                    {"name": "blocks"},
                ],
            },
        ),
        "graph_idx",
        "graph",
    )
    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "doc-a": {
                "title": "anchor",
                "_edges": {
                    "graph_idx": {
                        "knows": [
                            {"target": "doc-b", "weight": 1.0},
                            {"target": "doc-c", "weight": 1.0},
                        ]
                    }
                },
            },
            "doc-b": {
                "title": "with optional",
                "_edges": {
                    "graph_idx": {
                        "likes": [{"target": "doc-d", "weight": 1.0}],
                        "blocks": [{"target": "doc-c", "weight": 1.0}],
                    }
                },
            },
            "doc-c": {"title": "without optional"},
            "doc-d": {"title": "optional target"},
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 4

    branch = {
        "anchor": "a",
        "nodes": {"a": {"filter": {"ids": ["doc-a"]}}, "b": {}, "c": {}},
        "edges": [
            {"from": "a", "to": "b", "types": ["knows"]},
            {"from": "a", "to": "c", "types": ["knows"]},
        ],
        "where": {"not_equal": {"left": {"alias": "b"}, "right": {"alias": "c"}}},
    }
    query_payload = {
        "graph_queries": {
            "branch": {
                "index": "graph_idx",
                "match": branch,
                "return": {"bindings": ["b", "c"], "limit": 10},
            },
            "negative": {
                "index": "graph_idx",
                "match": {
                    **branch,
                    "where": {
                        "and": [
                            branch["where"],
                            {
                                "not_exists": {
                                    "edges": [
                                        {"from": "b", "to": "c", "types": ["blocks"]}
                                    ]
                                }
                            },
                        ]
                    },
                },
                "return": {"bindings": ["b", "c"], "limit": 10},
            },
            "optional": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {"a": {"filter": {"ids": ["doc-a"]}}, "b": {}},
                    "edges": [{"from": "a", "to": "b", "types": ["knows"]}],
                    "optional": [
                        {
                            "nodes": {"liked": {}},
                            "edges": [{"from": "b", "to": "liked", "types": ["likes"]}],
                        }
                    ],
                },
                "return": {"bindings": ["b", "liked"], "limit": 10},
            },
            "optional_counts": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {"a": {"filter": {"ids": ["doc-a"]}}, "b": {}},
                    "edges": [{"from": "a", "to": "b", "types": ["knows"]}],
                    "optional": [
                        {
                            "nodes": {"liked": {}},
                            "edges": [{"from": "b", "to": "liked", "types": ["likes"]}],
                        }
                    ],
                },
                "return": {
                    "aggregates": {
                        "rows": {"count": "*"},
                        "liked": {"count": "liked"},
                        "unique_liked": {"count": "liked", "distinct": True},
                    }
                },
            },
            "counts": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {"a": {"filter": {"ids": ["doc-a"]}}, "b": {}},
                    "edges": [{"from": "a", "to": "b", "types": ["knows"]}],
                },
                "return": {
                    "aggregates": {
                        "rows": {"count": "*"},
                        "neighbors": {"count": "b", "distinct": True},
                    }
                },
            },
        },
        "limit": 10,
    }

    results = wait_until(
        lambda: (
            value
            if (value := backup_api.query_table(table_name, query_payload))
            .get("responses", [{}])[0]
            .get("graph_results", {})
            .get("counts", {})
            .get("aggregates", {})
            .get("rows", {})
            .get("value")
            == "2"
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert results is not None
    graph_results = results["responses"][0]["graph_results"]
    assert len(graph_results["branch"]["rows"]) == 2
    assert len(graph_results["negative"]["rows"]) == 1
    optional_rows = graph_results["optional"]["rows"]
    assert {row["b"]["key"] for row in optional_rows} == {"doc-b", "doc-c"}
    assert any(row["liked"] is None for row in optional_rows)
    assert any(row["liked"] and row["liked"]["key"] == "doc-d" for row in optional_rows)
    assert graph_results["optional_counts"]["aggregates"] == {
        "rows": {"value": "2", "exact": True},
        "liked": {"value": "1", "exact": True},
        "unique_liked": {"value": "1", "exact": True},
    }
    assert graph_results["counts"]["aggregates"]["neighbors"] == {
        "value": "2",
        "exact": True,
    }


def test_stateful_graph_lsqb_q1_q9_exact_conformance(backup_api):
    """Exercise the nine authoritative LSQB patterns through the public graph DSL."""
    table_name = f"graph_lsqb_{time.time_ns()}"
    # Reverse MATCH expansion is source-shard-local internally; running the
    # conformance corpus across two shards guards against target-owner-only
    # implementations that silently undercount after a split.
    created = _create_stateful_table(backup_api, table_name, num_shards=2)
    assert created["name"] == table_name

    # Exact MATCH anchor filters deliberately require native predicate
    # coverage. Install that coverage instead of letting this conformance test
    # depend on an unbounded stored-document scan.
    backup_api.update_schema(
        table_name,
        {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "additionalProperties": True,
                        "properties": {
                            "type": {
                                "type": "keyword",
                            }
                        },
                    }
                }
            },
        },
    )
    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "social_predicates",
            {
                "name": "social_predicates",
                "type": "algebraic",
                "derive_from_schema": True,
            },
        ),
        "social_predicates",
        "algebraic",
    )

    def predicates_ready() -> dict | None:
        try:
            return ready_index_status(
                backup_api.get_index(table_name, "social_predicates"),
                until="complete",
                require_query_fresh=True,
            )
        except requests.RequestException:
            return None

    assert wait_until(predicates_ready, timeout_s=120.0, interval_s=0.25) is not None

    edge_types = [
        "IS_PART_OF",
        "IS_LOCATED_IN",
        "HAS_MEMBER",
        "CONTAINER_OF",
        "REPLY_OF",
        "HAS_TAG",
        "HAS_TYPE",
        "KNOWS",
        "HAS_CREATOR",
        "LIKES",
        "HAS_INTEREST",
    ]
    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "social",
            {
                "name": "social",
                "type": "graph",
                "edge_types": [{"name": edge_type} for edge_type in edge_types],
            },
        ),
        "social",
        "graph",
    )

    def doc(label: str, edges: dict | None = None) -> dict:
        value = {"type": label}
        if edges:
            value["_edges"] = {"social": edges}
        return value

    inserts = {
        "country": doc("Country"),
        "city-1": doc("City", {"IS_PART_OF": [{"target": "country"}]}),
        "city-2": doc("City", {"IS_PART_OF": [{"target": "country"}]}),
        "city-3": doc("City", {"IS_PART_OF": [{"target": "country"}]}),
        "person-a": doc(
            "Person",
            {
                "IS_LOCATED_IN": [{"target": "city-1"}],
                "KNOWS": [{"target": "person-b"}],
            },
        ),
        "person-b": doc(
            "Person",
            {
                "IS_LOCATED_IN": [{"target": "city-2"}],
                "KNOWS": [{"target": "person-c"}],
            },
        ),
        "person-c": doc(
            "Person",
            {
                "IS_LOCATED_IN": [{"target": "city-3"}],
                "KNOWS": [{"target": "person-a"}],
            },
        ),
        "forum": doc(
            "Forum",
            {
                "HAS_MEMBER": [{"target": "person-a"}],
                "CONTAINER_OF": [{"target": "post-q1"}],
            },
        ),
        "post-q1": doc("Post"),
        "comment-q1": doc(
            "Comment",
            {
                "REPLY_OF": [{"target": "post-q1"}],
                "HAS_TAG": [{"target": "tag-q1"}],
            },
        ),
        "tag-q1": doc("Tag", {"HAS_TYPE": [{"target": "tag-class"}]}),
        "tag-class": doc("TagClass"),
        "comment-q2": doc(
            "Comment",
            {
                "HAS_CREATOR": [{"target": "person-a"}],
                "REPLY_OF": [{"target": "post-q2"}],
            },
        ),
        "post-q2": doc("Post", {"HAS_CREATOR": [{"target": "person-b"}]}),
        "chain-a": doc("Person", {"KNOWS": [{"target": "chain-b"}]}),
        "chain-b": doc("Person", {"KNOWS": [{"target": "chain-c"}]}),
        "chain-c": doc(
            "Person",
            {
                "HAS_INTEREST": [{"target": "interest-tag"}],
            },
        ),
        "interest-tag": doc("Tag"),
        "creator": doc("Person"),
        "liker": doc("Person", {"LIKES": [{"target": "message-optional"}]}),
        "message-optional": doc(
            "Message",
            {
                "HAS_TAG": [{"target": "tag-q4"}],
                "HAS_CREATOR": [{"target": "creator"}],
            },
        ),
        "message-no-optional": doc(
            "Message",
            {
                "HAS_TAG": [{"target": "tag-q4"}],
                "HAS_CREATOR": [{"target": "creator"}],
            },
        ),
        "comment-optional": doc(
            "Comment", {"REPLY_OF": [{"target": "message-optional"}]}
        ),
        "tag-q4": doc("Tag"),
        "message-q5": doc("Message", {"HAS_TAG": [{"target": "tag-left"}]}),
        "comment-q5": doc(
            "Comment",
            {
                "REPLY_OF": [{"target": "message-q5"}],
                "HAS_TAG": [{"target": "tag-right"}],
            },
        ),
        "comment-q8-blocked": doc(
            "Comment",
            {
                "REPLY_OF": [{"target": "message-q5"}],
                "HAS_TAG": [{"target": "tag-left"}, {"target": "tag-right"}],
            },
        ),
        "tag-left": doc("Tag"),
        "tag-right": doc("Tag"),
    }
    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts=inserts,
        sync_level="full_index",
    )
    assert batch["inserted"] == len(inserts)
    assert wait_until(predicates_ready, timeout_s=120.0, interval_s=0.25) is not None

    # Index creation/reconciliation is asynchronous. full_index waits for
    # indexed writes, not installation of a newly requested graph incarnation;
    # predicate readiness alone does not establish graph readiness.
    def graph_ready() -> dict | None:
        return ready_index_status(
            backup_api.get_index(table_name, "social"),
            until="complete",
            require_query_fresh=True,
        )

    assert wait_until(graph_ready, timeout_s=120.0, interval_s=0.25) is not None

    def node(label: str) -> dict:
        return {"filter": {"term": label, "path": "/type"}}

    def count_query(nodes: dict, edges: list, *, where=None, optional=None) -> dict:
        match = {"anchor": next(iter(nodes)), "nodes": nodes, "edges": edges}
        if where is not None:
            match["where"] = where
        if optional is not None:
            match["optional"] = optional
        return {
            "index": "social",
            "match": match,
            "return": {"aggregates": {"count": {"count": "*"}}},
        }

    def neq(left, right):
        return {"not_equal": {"left": {"alias": left}, "right": {"alias": right}}}

    queries = {
        "q1": count_query(
            {
                "country": node("Country"),
                "city": node("City"),
                "person": node("Person"),
                "forum": node("Forum"),
                "post": node("Post"),
                "comment": node("Comment"),
                "tag": node("Tag"),
                "tag_class": node("TagClass"),
            },
            [
                {"from": "city", "to": "country", "types": ["IS_PART_OF"]},
                {"from": "person", "to": "city", "types": ["IS_LOCATED_IN"]},
                {"from": "forum", "to": "person", "types": ["HAS_MEMBER"]},
                {"from": "forum", "to": "post", "types": ["CONTAINER_OF"]},
                {"from": "comment", "to": "post", "types": ["REPLY_OF"]},
                {"from": "comment", "to": "tag", "types": ["HAS_TAG"]},
                {"from": "tag", "to": "tag_class", "types": ["HAS_TYPE"]},
            ],
        ),
        "q2": count_query(
            {
                "person1": node("Person"),
                "person2": node("Person"),
                "comment": node("Comment"),
                "post": node("Post"),
            },
            [
                {
                    "from": "person1",
                    "to": "person2",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {"from": "comment", "to": "person1", "types": ["HAS_CREATOR"]},
                {"from": "comment", "to": "post", "types": ["REPLY_OF"]},
                {"from": "post", "to": "person2", "types": ["HAS_CREATOR"]},
            ],
        ),
        "q3": count_query(
            {
                "country": node("Country"),
                "person1": node("Person"),
                "city1": node("City"),
                "person2": node("Person"),
                "city2": node("City"),
                "person3": node("Person"),
                "city3": node("City"),
            },
            [
                {"from": "person1", "to": "city1", "types": ["IS_LOCATED_IN"]},
                {"from": "city1", "to": "country", "types": ["IS_PART_OF"]},
                {"from": "person2", "to": "city2", "types": ["IS_LOCATED_IN"]},
                {"from": "city2", "to": "country", "types": ["IS_PART_OF"]},
                {"from": "person3", "to": "city3", "types": ["IS_LOCATED_IN"]},
                {"from": "city3", "to": "country", "types": ["IS_PART_OF"]},
                {
                    "from": "person1",
                    "to": "person2",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {
                    "from": "person2",
                    "to": "person3",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {
                    "from": "person3",
                    "to": "person1",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
            ],
        ),
        "q4": count_query(
            {
                "tag": node("Tag"),
                "message": node("Message"),
                "creator": node("Person"),
                "liker": node("Person"),
                "comment": node("Comment"),
            },
            [
                {"from": "message", "to": "tag", "types": ["HAS_TAG"]},
                {"from": "message", "to": "creator", "types": ["HAS_CREATOR"]},
                {"from": "liker", "to": "message", "types": ["LIKES"]},
                {"from": "comment", "to": "message", "types": ["REPLY_OF"]},
            ],
        ),
        "q5": count_query(
            {
                "tag1": node("Tag"),
                "message": node("Message"),
                "comment": node("Comment"),
                "tag2": node("Tag"),
            },
            [
                {"from": "message", "to": "tag1", "types": ["HAS_TAG"]},
                {"from": "comment", "to": "message", "types": ["REPLY_OF"]},
                {"from": "comment", "to": "tag2", "types": ["HAS_TAG"]},
            ],
            where=neq("tag1", "tag2"),
        ),
        "q6": count_query(
            {
                "person1": node("Person"),
                "person2": node("Person"),
                "person3": node("Person"),
                "tag": node("Tag"),
            },
            [
                {
                    "from": "person1",
                    "to": "person2",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {
                    "from": "person2",
                    "to": "person3",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {"from": "person3", "to": "tag", "types": ["HAS_INTEREST"]},
            ],
            where=neq("person1", "person3"),
        ),
        "q7": count_query(
            {
                "tag": node("Tag"),
                "message": node("Message"),
                "creator": node("Person"),
            },
            [
                {"from": "message", "to": "tag", "types": ["HAS_TAG"]},
                {"from": "message", "to": "creator", "types": ["HAS_CREATOR"]},
            ],
            optional=[
                {
                    "nodes": {"liker": node("Person")},
                    "edges": [{"from": "liker", "to": "message", "types": ["LIKES"]}],
                },
                {
                    "nodes": {"comment": node("Comment")},
                    "edges": [
                        {"from": "comment", "to": "message", "types": ["REPLY_OF"]}
                    ],
                },
            ],
        ),
        "q8": count_query(
            {
                "tag1": node("Tag"),
                "message": node("Message"),
                "comment": node("Comment"),
                "tag2": node("Tag"),
            },
            [
                {"from": "message", "to": "tag1", "types": ["HAS_TAG"]},
                {"from": "comment", "to": "message", "types": ["REPLY_OF"]},
                {"from": "comment", "to": "tag2", "types": ["HAS_TAG"]},
            ],
            where={
                "and": [
                    {
                        "not_exists": {
                            "edges": [
                                {"from": "comment", "to": "tag1", "types": ["HAS_TAG"]}
                            ]
                        }
                    },
                    neq("tag1", "tag2"),
                ]
            },
        ),
        "q9": count_query(
            {
                "person1": node("Person"),
                "person2": node("Person"),
                "person3": node("Person"),
                "tag": node("Tag"),
            },
            [
                {
                    "from": "person1",
                    "to": "person2",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {
                    "from": "person2",
                    "to": "person3",
                    "direction": "both",
                    "types": ["KNOWS"],
                },
                {"from": "person3", "to": "tag", "types": ["HAS_INTEREST"]},
            ],
            where={
                "and": [
                    {
                        "not_exists": {
                            "edges": [
                                {
                                    "from": "person1",
                                    "to": "person3",
                                    "direction": "both",
                                    "types": ["KNOWS"],
                                }
                            ]
                        }
                    },
                    neq("person1", "person3"),
                ]
            },
        ),
    }
    expected = {
        "q1": "1",
        "q2": "1",
        "q3": "6",
        "q4": "1",
        "q5": "2",
        "q6": "1",
        "q7": "2",
        "q8": "1",
        "q9": "1",
    }
    query_names = list(expected)
    # Keep each request within the public eight-MATCH admission budget while retaining named
    # multi-operation coverage. Raising the server budget here would weaken the production guard.
    query_batches = [
        {name: queries[name] for name in query_names[:8]},
        {name: queries[name] for name in query_names[8:]},
    ]

    def exact_counts() -> dict | None:
        actual = {}
        for query_batch in query_batches:
            response = backup_api.query_table(
                table_name, {"graph_queries": query_batch, "limit": 10}
            )
            graph_results = response.get("responses", [{}])[0].get("graph_results", {})
            actual.update(
                {
                    name: result.get("aggregates", {}).get("count")
                    for name, result in graph_results.items()
                }
            )
        if all(
            actual.get(name) == {"value": count, "exact": True}
            for name, count in expected.items()
        ):
            return actual
        return None

    counts = wait_until(exact_counts, timeout_s=120.0, interval_s=0.5)
    assert counts == {
        name: {"value": count, "exact": True} for name, count in expected.items()
    }


def test_stateful_graph_pattern_max_results_limit(backup_api):
    table_name = f"graph_pattern_limit_{time.time_ns()}"

    created = backup_api.create_table(table_name, num_shards=3)
    assert created["name"] == table_name

    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {
                "name": "graph_idx",
                "type": "graph",
                "edge_types": [{"name": "knows"}],
            },
        ),
        "graph_idx",
        "graph",
    )

    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "doc-a": {
                "title": "alpha",
                "_edges": {
                    "graph_idx": {
                        "knows": [
                            {"target": "doc-b", "weight": 1.0},
                            {"target": "doc-c", "weight": 1.0},
                            {"target": "doc-d", "weight": 1.0},
                        ]
                    }
                },
            },
            "doc-b": {"title": "beta"},
            "doc-c": {"title": "gamma"},
            "doc-d": {"title": "delta"},
            "doc-x": {
                "title": "second anchor",
                "_edges": {
                    "graph_idx": {
                        "knows": [
                            {"target": "doc-y", "weight": 1.0},
                            {"target": "doc-z", "weight": 1.0},
                        ]
                    }
                },
            },
            "doc-y": {"title": "epsilon"},
            "doc-z": {"title": "zeta"},
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 7

    query_payload = {
        "graph_queries": {
            "limited": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {
                        "a": {},
                        "b": {},
                    },
                    "edges": [{"from": "a", "to": "b", "types": ["knows"]}],
                },
                "return": {"bindings": ["b"], "limit": 2},
            },
            "counts": {
                "index": "graph_idx",
                "match": {
                    "anchor": "a",
                    "nodes": {"a": {}, "b": {}},
                    "edges": [{"from": "a", "to": "b", "types": ["knows"]}],
                },
                "return": {
                    "aggregates": {
                        "rows": {"count": "*"},
                        "neighbors": {"count": "b", "distinct": True},
                    }
                },
            },
        },
        "limit": 10,
    }
    limited = wait_until(
        lambda: (
            result
            if (
                result := _query_graph_result(
                    backup_api, table_name, query_payload, "limited"
                )
            )
            is not None
            and len(result.get("rows", [])) == 2
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert limited is not None
    assert len(limited["rows"]) == 2
    assert limited["stats"] == {"returned_items": 2, "truncated": True}
    counts = wait_until(
        lambda: (
            result
            if (
                result := _query_graph_result(
                    backup_api, table_name, query_payload, "counts"
                )
            )
            is not None
            and result.get("aggregates", {}).get("rows", {}).get("value") == "5"
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert counts is not None
    assert counts["aggregates"] == {
        "rows": {"value": "5", "exact": True},
        "neighbors": {"value": "5", "exact": True},
    }


def test_stateful_stage_shaped_query_fuses_traversal_retrievers(backup_api):
    """`retrievers`, `fusion` and `graph` lower onto the executor (query-api.md)."""
    table_name = f"graph_stages_{time.time_ns()}"
    created = _create_stateful_table(backup_api, table_name, num_shards=1)
    assert created["name"] == table_name
    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {"name": "graph_idx", "type": "graph", "edge_types": [{"name": "cites"}]},
        ),
        "graph_idx",
        "graph",
    )
    batch = _batch_write_stateful(
        backup_api,
        table_name,
        inserts={
            "doc-a": {
                "title": "alpha",
                "_edges": {"graph_idx": {"cites": [{"target": "doc-b"}]}},
            },
            "doc-b": {
                "title": "beta",
                "_edges": {"graph_idx": {"cites": [{"target": "doc-c"}]}},
            },
            "doc-c": {"title": "gamma"},
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 3

    def hit_ids(result):
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    # A traversal retriever fuses the documents reached from the text hit.
    fused_payload = {
        "retrievers": {
            "text": {"text": {"query": {"match": {"field": "title", "text": "alpha"}}}},
            "near": {
                "traverse": {
                    "index": "graph_idx",
                    "start": {"result_ref": "$retrievers.text", "limit": 1},
                    "edge_types": ["cites"],
                    "max_depth": 2,
                }
            },
        },
        "fusion": {"method": "rrf", "weights": {"text": 1, "near": 1}},
        "execution": {"timeout_ms": 30000},
        "limit": 10,
    }
    fused = wait_until(
        lambda: (
            result
            if (result := _try_query_table(backup_api, table_name, fused_payload))
            is not None
            and {"doc-b", "doc-c"} <= set(hit_ids(result))
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    if fused is None:
        # Surface the response or error the wait loop discarded.
        try:
            detail = backup_api.query_table(table_name, fused_payload)
        except requests.RequestException as err:
            detail = err
        raise AssertionError(
            f"traversal retriever never fused reached documents: {detail}"
        )
    ids = hit_ids(fused)
    assert ids[0] == "doc-a", ids
    # One hop scores 1/2 and two hops 1/3, so doc-b outranks doc-c.
    assert ids.index("doc-b") < ids.index("doc-c"), ids

    # Several text retrievers fuse as separate lists.
    multi_payload = {
        "retrievers": {
            "first": {
                "text": {"query": {"match": {"field": "title", "text": "alpha"}}}
            },
            "second": {
                "text": {"query": {"match": {"field": "title", "text": "beta"}}}
            },
        },
        "fusion": {"weights": {"first": 2, "second": 1}},
        "limit": 10,
    }
    multi = backup_api.query_table(table_name, multi_payload)
    assert hit_ids(multi)[:2] == ["doc-a", "doc-b"], hit_ids(multi)

    # A retriever's own filter narrows only its list.
    filtered_payload = {
        "retrievers": {
            "first": {
                "text": {"query": {"match": {"field": "title", "text": "alpha"}}},
                "filter": {"term": {"field": "title", "value": "no such title"}},
            },
            "second": {
                "text": {"query": {"match": {"field": "title", "text": "beta"}}}
            },
        },
        "limit": 10,
    }
    filtered = backup_api.query_table(table_name, filtered_payload)
    assert hit_ids(filtered) == ["doc-b"], hit_ids(filtered)

    # `graph` and `$hits` are the stage spellings of `graph_queries` and
    # `$query_results`; `query` beside retrievers only filters.
    graph_payload = {
        "query": {
            "bool": {"must_not": [{"term": {"field": "title", "value": "gamma"}}]}
        },
        "retrievers": {
            "text": {"text": {"query": {"match": {"field": "title", "text": "alpha"}}}}
        },
        "graph": {
            "next": {
                "index": "graph_idx",
                "traverse": {
                    "start": {"result_ref": "$hits", "limit": 1},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }
    graph_result = _wait_for_graph_result(
        backup_api,
        table_name,
        graph_payload,
        "next",
        lambda result: [node["key"] for node in result.get("nodes", [])] == ["doc-b"],
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert graph_result is not None

    # Mixing a stage with the field it replaces is a 400.
    with pytest.raises(requests.HTTPError) as mixed:
        backup_api.query_table(
            table_name,
            {"fusion": {"method": "rrf"}, "merge_config": {"strategy": "rrf"}},
        )
    assert mixed.value.response.status_code == 400, mixed.value.response.text


def test_stateful_stage_shaped_query_fuses_traversal_retrievers_across_shards(
    backup_api,
):
    """The coordinator path (docs/design/query-api.md "Implementation"):

    a `traverse` retriever seeded from the global start list, reaching nodes
    on any shard, and fused globally with the other lists. With a single
    shard this is the same executor path as
    `test_stateful_stage_shaped_query_fuses_traversal_retrievers`; here the
    table has several shards, so the seed and most of the reached documents
    are virtually certain to land on different shards.
    """
    table_name = f"graph_stages_xshard_{time.time_ns()}"
    created = _create_stateful_table(backup_api, table_name, num_shards=3)
    assert created["name"] == table_name
    assert_created_index(
        _create_index(
            backup_api,
            table_name,
            "graph_idx",
            {"name": "graph_idx", "type": "graph", "edge_types": [{"name": "cites"}]},
        ),
        "graph_idx",
        "graph",
    )

    leaf_ids = [f"leaf-{i}" for i in range(18)]
    inserts = {
        "seed": {
            "title": "alpha",
            "_edges": {
                "graph_idx": {
                    "cites": [{"target": leaf} for leaf in leaf_ids]
                    + [{"target": "blocked-leaf"}]
                }
            },
        },
        "blocked-leaf": {"title": "gamma", "blocked": True},
    }
    for leaf in leaf_ids:
        inserts[leaf] = {"title": "gamma", "blocked": False}
    batch = _batch_write_stateful(
        backup_api, table_name, inserts=inserts, sync_level="full_index"
    )
    assert batch["inserted"] == len(inserts)

    def hit_ids(result):
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    def traversal_payload(extra_query=None):
        payload = {
            "retrievers": {
                "text": {
                    "text": {"query": {"match": {"field": "title", "text": "alpha"}}}
                },
                "near": {
                    "traverse": {
                        "index": "graph_idx",
                        "start": {"result_ref": "$retrievers.text", "limit": 1},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                    }
                },
            },
            "fusion": {"method": "rrf", "weights": {"text": 1, "near": 1}},
            "execution": {"timeout_ms": 30000},
            "limit": 50,
        }
        if extra_query is not None:
            payload["query"] = extra_query
        return payload

    # Every leaf -- almost all on a different shard than the seed -- is
    # reached and fused into one globally ranked result, alongside the
    # blocked leaf which no filter excludes yet.
    fused_payload = traversal_payload()
    fused = wait_until(
        lambda: (
            result
            if (result := _try_query_table(backup_api, table_name, fused_payload))
            is not None
            and {"seed", "blocked-leaf", *leaf_ids} <= set(hit_ids(result))
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    if fused is None:
        try:
            detail = backup_api.query_table(table_name, fused_payload)
        except requests.RequestException as err:
            detail = err
        raise AssertionError(
            "cross-shard traversal retriever never fused every reached "
            f"document: {detail}"
        )
    # The seed leads the text list and the first leaf (by id) leads the
    # traversal list; under RRF they tie for the top score, and ties order by id.
    top = fused["responses"][0]["hits"]["hits"]
    assert top[0]["_score"] == top[1]["_score"], top[:2]
    assert {top[0]["_id"], top[1]["_id"]} == {"seed", "blocked-leaf"}, hit_ids(fused)

    # A `query` filter excludes a reached document across shards exactly as
    # it does within one shard: the blocked leaf never appears, while every
    # other leaf -- reached through the same traversal -- still does.
    filtered_payload = traversal_payload(
        {"bool": {"must_not": [{"term": {"field": "blocked", "value": True}}]}}
    )
    filtered = wait_until(
        lambda: (
            result
            if (result := _try_query_table(backup_api, table_name, filtered_payload))
            is not None
            and {"seed", *leaf_ids} <= set(hit_ids(result))
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert filtered is not None
    assert "blocked-leaf" not in hit_ids(filtered), hit_ids(filtered)


@pytest.mark.fresh_antfly_process
@pytest.mark.parametrize("scoped", [False, True], ids=["default", "scoped"])
def test_stateful_join_reviewed_claims_to_graph(stateful_api, scoped):
    api = stateful_api
    table = f"claims_graph_{time.time_ns()}"
    database = f"claims_{time.time_ns()}" if scoped else "default"
    if scoped:
        api.post(f"/databases/{database}", {})
    path = (
        f"/databases/{database}/namespaces/public/tables/{table}"
        if scoped
        else f"/tables/{table}"
    )
    api.post(
        path,
        {
            "num_shards": 1,
            "indexes": {
                "knowledge": {
                    "type": "graph",
                    "edge_types": [{"name": "link", "field": "links"}],
                }
            },
        },
    )
    api.post(
        path + "/batch",
        {
            "inserts": {"root": {"links": ["pilot"]}, "pilot": {"stage": "pilot"}},
            "sync_level": "full_index",
        },
    )
    root = api.url.removesuffix("/db/v1") + "/memory/v1/spaces"
    space = f"review_{time.time_ns()}"
    url = f"{root}/{space}"

    def call(method, path, body=None, status=200, *, wait_for_storage=False):
        headers = {
            "Idempotency-Key": f"review-{time.time_ns()}",
            "x-antfly-database": database,
        }

        def attempt():
            response = api.s.request(
                method, path, json=body, headers=headers, timeout=30
            )
            if wait_for_storage and response.status_code == 503:
                assert response.json()["retryable"], response.text
                return None
            assert response.status_code == status, response.text
            return response.json()

        if wait_for_storage:
            result = wait_until(attempt, timeout_s=30, interval_s=0.25)
            assert result is not None, "memory space did not become ready"
            return result
        return attempt()

    call(
        "POST",
        root,
        {"space": space, "config": {"intake_screening": {"mode": "redact"}}},
        201,
        wait_for_storage=True,
    )
    try:
        call(
            "POST",
            url + "/observations",
            {
                "recorded_at": 100,
                "evidence": [
                    {
                        "id": "e",
                        "source_id": "s",
                        "source_version": "1",
                        "text": "Pilot",
                    }
                ],
                "assertions": [
                    {
                        "id": "review",
                        "subject": "pilot",
                        "predicate": "stage",
                        "value": "pilot",
                        "statement": "Pilot",
                        "evidence": [{"id": "e"}],
                    }
                ],
            },
        )
        query = {
            "limit": 0,
            "graph_queries": {
                "links": {
                    "index": "knowledge",
                    "traverse": {"start": {"keys": ["root"]}, "max_depth": 1},
                }
            },
        }
        request = {
            "table": table,
            "graph": "links",
            "query": query,
            "claims": {"known_at": 100, "lifecycle": "active"},
        }
        joined = call("POST", url + "/join", request)
        assert joined["matches"] == [{"row": 0, "claim": 0}]
        assert joined["claims"]["items"][0]["assertion"]["id"] == "review"
        request["claims"]["known_at"] = 99
        assert call("POST", url + "/join", request)["matches"] == []
    finally:
        state = call("GET", url)["state"]
        delete = {"table_id": state["table_id"], "expected_revision": state["revision"]}
        call("DELETE", url, {**delete, "expected_revision": state["revision"] - 1}, 409)
        call("DELETE", url, delete)
        call("GET", url, status=404)
