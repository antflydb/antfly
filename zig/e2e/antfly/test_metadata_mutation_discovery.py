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

"""Exercise metadata routing and mutation recovery under transport failures."""

import json
import threading
import time
from dataclasses import dataclass
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
import test_backup_restore as backups
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    internal_service_headers,
    setting_authority_header,
)
from helpers import (
    assert_unknown_ddl,
    execute_distributed_sql,
    retryable_catalog_rebind,
    wait_until,
)
from replication_coverage import assert_catalog_outcome
from test_graph import _add_taxonomy_to_hosted_table
from test_system_catalog import _cold_routine_backends, _committed_sql_catalog_receipt

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
DDL_REPLY_TARGETS = {
    "sequence_reply": "sequence",
    "role_reply": "authorization",
    "type_reply": "type",
    "label_reply": "catalog",
    "label_denied": "catalog",
    "label_unproven": "catalog",
    "routine_reply": "routine",
    "cast_reply": "cast",
}
TABLE_MUTATION = "/internal/v1/raft-mutations/table-topology"


@dataclass
class CatalogReply:
    upstream: str
    mutation: dict
    success: dict | bool
    replayed: bool = False
    decoder_prepared: bool = False
    refused_cohort_reads: int = 0

    def matches_outcome(self, operation, request):
        # Sequences echo the mutation. Other DDL uses an observation
        # bound to the same admission nonce, caller and target.
        if operation == "sql_catalog_outcome":
            # SECURITY LABEL uses the ordinary journal. A metadata read
            # for a concurrent DDL in this schema must pass through.
            target = request["target"]
            mutation = self.mutation["mutation"]
            return (
                request["admission"] == self.mutation["sql_catalog_admission"]
                and request["expected_revision"] == self.mutation["expected_revision"]
                and all(
                    target[key] == mutation[key]
                    for key in ("kind", "action", "database", "namespace", "name")
                )
            )
        if operation == "sql_authorization_outcome":
            scope = ("actor", "label")
        elif operation == "sql_type_outcome":
            # Type observations use the integrity encoder. It writes byte
            # slices as arrays and includes a null optional command fence.
            request = {
                **request,
                "target": {
                    key: bytes(value).decode()
                    for key, value in request["target"].items()
                },
                "admission": {
                    key: value
                    for key, value in request["admission"].items()
                    if value is not None
                },
            }
            scope = ("target", "namespace_id")
        elif operation == "sql_routine_outcome":
            scope = ("target", "namespace_id")
        elif operation == "sql_cast_outcome":
            scope = ("database", "database_id")
            if request["pair"] != self.mutation["operation"]["create"]["pair"]:
                return False
        else:
            return request == self.mutation
        return request["operation"] == "create" and all(
            request[key] == self.mutation[key]
            for key in ("incarnation", "admission", *scope)
        )


@pytest.fixture
def metadata_transport_fault(monkeypatch, request):
    stopped = threading.Event()
    observed = threading.Event()
    enabled = threading.Event()
    fault_lock = threading.Lock()
    proxies = []
    threads = []
    mode = getattr(request, "param", None)
    stall_all = mode == "all"
    prepared_action = {
        "prepared_handoff_reply": "handoff",
        "prepared_abort_reply": "abort",
        "prepared_abort_unconfirmed": "abort",
    }.get(mode)
    drop_cohort = mode in ("cohort_reply", "cohort_unconfirmed")
    ddl_target = DDL_REPLY_TARGETS.get(mode)
    drop_ddl = ddl_target is not None
    drop_schema = mode in ("schema_reply", "schema_rediscovery")
    rejected = set()
    rediscovered = set()
    drop_table = mode == "drop_reply"
    drop_create = mode in ("create_reply", "create_unconfirmed")
    table_reply = drop_create or drop_schema or drop_table
    withheld_outcome = None
    if drop_ddl:
        withheld_outcome = f"sql_{ddl_target}_outcome"
    elif mode == "prepared_abort_unconfirmed":
        withheld_outcome = "sql_prepared_outcome"
    committed_reply = []
    refused_labels = []
    decoder_prepared = threading.Event()
    handoff_operation = None
    exact_outcome = threading.Event()
    fault_path = "/metadata/v1/status" if stall_all else "/metadata/v1/runtime-topology"

    class Proxy(BaseHTTPRequestHandler):
        def forward(self):
            try:
                self.forward_once()
            except (requests.ConnectionError, requests.Timeout):
                # During a cold restart the upstream can disappear before or
                # after delivery. Keep the outcome ambiguous on this hop.
                self.close_connection = True

        def forward_once(self):
            nonlocal handoff_operation
            with fault_lock:
                if (
                    self.command == "GET"
                    and self.path == fault_path
                    and self.server.upstream in rejected
                ):
                    rediscovered.add(self.server.upstream)
                stall = (
                    enabled.is_set()
                    and not (prepared_action or drop_ddl or table_reply or drop_cohort)
                    and (stall_all or not observed.is_set())
                    and self.command == "GET"
                    and self.path == fault_path
                )
                if stall:
                    observed.set()
            if stall:
                # Keep the request pending beyond the complete mutation budget.
                # Other routes continue forwarding normally.
                stopped.wait(30.0)
                self.close_connection = True
                return
            # Descriptor admission is remote I/O, not an index-build quantum.
            # Keep it slower than the 25 ms repair slice so restore must make
            # progress even when catalog requests have ordinary network latency.
            if (
                enabled.is_set()
                and not (drop_ddl or table_reply or drop_cohort)
                and self.path.startswith("/internal/v2/catalog/")
            ):
                time.sleep(0.05)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            call = (
                json.loads(body)
                if (prepared_action or drop_ddl or drop_create or drop_cohort)
                and (
                    enabled.is_set()
                    or ((drop_create or drop_ddl) and observed.is_set())
                )
                and self.command == "POST"
                and self.path == "/internal/v1/system-catalog"
                else {}
            )
            cohort = call.get("backup_cohort_write", {})
            cohort_admission = drop_cohort and cohort.get("expected_revision") == 0
            cohort_read = False
            if drop_cohort and (cohort_admission or "backup_cohort_read" in call):
                refuse_read = False
                with fault_lock:
                    if committed_reply:
                        if cohort_admission:
                            committed_reply[0].replayed = True
                        cohort_read = (
                            call.get("backup_cohort_read")
                            == committed_reply[0].mutation["job_id"]
                        )
                        if cohort_read and (
                            mode == "cohort_unconfirmed"
                            or not committed_reply[0].refused_cohort_reads
                        ):
                            committed_reply[0].refused_cohort_reads += 1
                            refuse_read = True
                if refuse_read:
                    self.send_error(503)
                    return
            create = call.get("mutate", {}).get("mutation", {})
            create_request = (
                drop_create
                and create.get("kind") == "table"
                and create.get("action") == "create"
            )
            schema_request = (
                drop_schema
                and enabled.is_set()
                and self.command == "POST"
                and self.path.endswith("/schema:mutate")
            )
            if schema_request and mode == "schema_rediscovery":
                # A newly visible voter may still refuse admission. Reject
                # each destination until the gateway refreshes its topology.
                with fault_lock:
                    if committed_reply:
                        # Count redelivery even when a different voter would
                        # refuse that particular attempt before admission.
                        committed_reply[0].replayed = True
                    refuse = self.server.upstream not in rediscovered
                    if refuse:
                        rejected.add(self.server.upstream)
                if refuse:
                    self.send_response(503)
                    self.send_header("X-Antfly-Metadata-Mutation-Not-Admitted", "true")
                    self.send_header(
                        "X-Antfly-Raft-Mutation-Outcome", "not-proposed-v1"
                    )
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
            drop_request = (
                drop_table
                and enabled.is_set()
                and self.command == "POST"
                and self.path == TABLE_MUTATION
                and json.loads(body).get("kind") == "drop_table"
            )
            if drop_ddl and "sql_sequence_prepare" in call:
                decoder_prepared.set()
            ddl = call.get(f"sql_{ddl_target}_mutate", {}) if drop_ddl else {}
            if mode in ("label_denied", "label_unproven") and enabled.is_set():
                if "sql_catalog_outcome" in call:
                    exact_outcome.set()
                if ddl.get("sql_security_label"):
                    # An upgrade response can also come from a proxy after
                    # forwarding the POST. Only an owner proof rules that out.
                    with fault_lock:
                        refused_labels.append(ddl["mutation"]["name"])
                    observed.set()
                    refusal = b"TableTopologyProtocolUpgradeRequired"
                    self.send_response(426)
                    if mode == "label_denied":
                        self.send_header(
                            "X-Antfly-Raft-Mutation-Outcome", "not-proposed-v1"
                        )
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("Content-Length", str(len(refusal)))
                    self.end_headers()
                    self.wfile.write(refusal)
                    return
            mutation = call.get("sql_prepared_mutate", {})
            operation = mutation.get("operation", {})
            advance = operation.get("advance", {})
            # Only one statement is sent while the fault is armed. Count
            # even a replay that regenerates its admission nonce.
            target_ddl = enabled.is_set() and bool(ddl)
            if mode == "label_reply" and not ddl.get("sql_security_label"):
                target_ddl = False
            with fault_lock:
                if committed_reply and (
                    create_request
                    or schema_request
                    or drop_request
                    or target_ddl
                    or (ddl and ddl == committed_reply[0].mutation)
                    or mutation == committed_reply[0].mutation
                ):
                    committed_reply[0].replayed = True
                block_outcome = (
                    withheld_outcome is not None
                    and (not drop_ddl or enabled.is_set())
                    and bool(committed_reply)
                    and withheld_outcome in call
                    and committed_reply[0].matches_outcome(
                        withheld_outcome, call[withheld_outcome]
                    )
                ) or (
                    mode == "create_unconfirmed"
                    and enabled.is_set()
                    and bool(committed_reply)
                    and call.get("resolve", {}).get("table")
                    == committed_reply[0].mutation["mutate"]["mutation"]["name"]
                )
            if block_outcome:
                # Prevent the initiating API from confirming this command.
                # The test can read the receipt directly after cold recovery.
                exact_outcome.set()
                self.send_error(503)
                return
            with requests.request(
                self.command,
                self.server.upstream + self.path,
                data=body,
                headers={
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() not in {"host", "connection", "content-length"}
                },
                timeout=10,
            ) as response:
                if (create_request or schema_request or drop_request) and response.ok:
                    with fault_lock:
                        if not committed_reply:
                            committed_reply.append(
                                CatalogReply(
                                    self.server.upstream,
                                    json.loads(body),
                                    response.json(),
                                )
                            )
                            observed.set()
                            if schema_request and mode == "schema_rediscovery":
                                # Same status, no proof. This time the real
                                # catalog has already applied the mutation.
                                self.send_error(503)
                            self.close_connection = True
                            return
                if call and response.ok:
                    with fault_lock:
                        if cohort_admission and committed_reply:
                            # Also catch attempts which overlapped the lost reply.
                            committed_reply[0].replayed = True
                        elif cohort_admission:
                            committed_reply.append(
                                CatalogReply(
                                    self.server.upstream, cohort, response.json()
                                )
                            )
                            observed.set()
                            self.close_connection = True
                            return
                        if cohort_read:
                            actual = response.json()
                            if (
                                actual
                                and actual.get("id")
                                == committed_reply[0].mutation["job_id"]
                            ):
                                exact_outcome.set()
                        admitted = operation.get("admit", {}).get("identity", {})
                        if (
                            prepared_action == "handoff"
                            and handoff_operation is None
                            and admitted.get("kind") == "graph_commit"
                            and "success" in (response.json() or {})
                        ):
                            handoff_operation = admitted["operation_id"]
                        if drop_ddl and target_ddl and not committed_reply:
                            success = (response.json() or {}).get("success")
                            if success is not None:
                                committed_reply.append(
                                    CatalogReply(
                                        self.server.upstream,
                                        ddl,
                                        success,
                                        decoder_prepared=decoder_prepared.is_set(),
                                    )
                                )
                                observed.set()
                                self.close_connection = True
                                return
                        if (
                            prepared_action
                            and not committed_reply
                            and prepared_action in advance.get("action", {})
                            and (
                                prepared_action != "handoff"
                                or (
                                    handoff_operation is not None
                                    and advance.get("owner", {}).get("operation_id")
                                    == handoff_operation
                                )
                            )
                            and "success" in (response.json() or {})
                        ):
                            committed_reply.append(
                                CatalogReply(
                                    self.server.upstream,
                                    mutation,
                                    response.json()["success"],
                                )
                            )
                            observed.set()
                            self.close_connection = True
                            return
                        if (
                            prepared_action
                            and committed_reply
                            and call.get("sql_prepared_outcome")
                            == committed_reply[0].mutation
                            and "success" in (response.json() or {})
                        ):
                            exact_outcome.set()
                self.send_response(response.status_code)
                for key, value in response.headers.items():
                    if key.lower() not in {
                        "connection",
                        "content-length",
                        "content-encoding",
                        "transfer-encoding",
                    }:
                        name = key.replace("\r", "").replace("\n", "")
                        field = value.replace("\r", "").replace("\n", "")
                        if name == key and field == value:
                            self.send_header(name, field)
                self.send_header("Content-Length", str(len(response.content)))
                self.send_header("Connection", "close")
                try:
                    self.end_headers()
                    self.wfile.write(response.content)
                except (BrokenPipeError, ConnectionResetError):
                    # Bounded/fanned-out catalog callers may abandon a response.
                    self.close_connection = True

        do_GET = forward
        do_POST = forward
        do_PUT = forward
        do_DELETE = forward

        def log_message(self, *args):
            pass

    original_command = backups.ThreeByThreeBackupCluster._data_command
    endpoints = {}

    def command_with_metadata_proxy(cluster, index):
        command = original_command(cluster, index)
        # Any serving data voter may finish a prepared handoff. Fault the
        # catalog operation regardless of which voter drives delivery.
        if index != 0 and prepared_action != "handoff":
            return command
        for upstream in cluster.metadata_admin_urls:
            if upstream in endpoints:
                continue
            proxy = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
            proxy.upstream = upstream
            proxy.daemon_threads = False
            thread = threading.Thread(target=proxy.serve_forever, daemon=True)
            thread.start()
            proxies.append(proxy)
            threads.append(thread)
            endpoints[upstream] = f"http://127.0.0.1:{proxy.server_port}"
        for i, arg in enumerate(command[:-1]):
            if arg == "--metadata-api":
                command[i + 1] = endpoints[command[i + 1]]
        return command

    monkeypatch.setattr(
        backups.ThreeByThreeBackupCluster,
        "_data_command",
        command_with_metadata_proxy,
    )
    try:
        if mode in ("label_denied", "label_unproven"):
            yield enabled, observed, exact_outcome, refused_labels
        else:
            yield enabled, observed, exact_outcome, committed_reply
    finally:
        stopped.set()
        for proxy in proxies:
            proxy.shutdown()
            proxy.server_close()
        for thread in threads:
            thread.join()


@pytest.fixture
def stalled_discovery_backup_cluster(
    metadata_transport_fault, three_by_three_backup_cluster
):
    # Isolate mutation discovery from the fixture's initial bootstrap reads.
    metadata_transport_fault[0].set()
    return three_by_three_backup_cluster


@backups.both_replication_backends
def test_backup_restore_discovers_leader_past_stalled_topology(
    stalled_discovery_backup_cluster, metadata_transport_fault
):
    try:
        backups.test_three_by_three_cluster_backup_restore_through_metadata_public_api(
            stalled_discovery_backup_cluster
        )
    except AssertionError as exc:
        exc.add_note(stalled_discovery_backup_cluster.debug_logs()[-24000:])
        raise
    assert metadata_transport_fault[1].is_set()


@backups.both_replication_backends
@pytest.mark.parametrize(
    ("metadata_transport_fault", "can_observe"),
    [
        pytest.param("cohort_reply", True, id="cohort_reply"),
        pytest.param("cohort_unconfirmed", False, id="cohort_unconfirmed"),
    ],
    indirect=["metadata_transport_fault"],
)
def test_backup_observes_admitted_cohort_after_reply_and_read_loss(
    stalled_discovery_backup_cluster, metadata_transport_fault, can_observe
):
    cluster = stalled_discovery_backup_cluster
    _, lost, confirmed, receipts = metadata_transport_fault
    table = "cohort_source"
    root = cluster.root / "cohort-reply"
    root.mkdir()
    repository = {
        "location": backups._file_location(root),
        "connection": backups.BACKUP_CONNECTION,
    }
    with requests.Session() as session:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {"row": {"title": "before"}}
        )
        reply = session.post(
            cluster.data_api_urls[0] + "/backup",
            json=dict(
                repository, backup_id="first", table_names=[table], format="portable"
            ),
            timeout=90,
        )
        assert lost.is_set(), (reply.text, cluster.debug_logs())
        (admission,) = receipts
        assert admission.success is True and not admission.replayed
        assert admission.refused_cohort_reads > 0
        assert confirmed.is_set() is can_observe
        if can_observe:
            assert backups._check_response(reply)["status"] == "completed"
        else:
            # The proxy saw a committed admission. Only the gateway lost
            # the proof. A fresh submission would create a second attempt.
            assert_catalog_outcome(reply, "backup_outcome_ambiguous")
            assert reply.json()["backup_id"] == "first"
            assert "Retry-After" not in reply.headers
        cluster.restart_cold_majority(metadata=True)
        listing = session.get(
            cluster.data_api_urls[1] + "/backups", params=repository, timeout=30
        )
        items = backups._check_response(listing)["backups"]
        if can_observe:
            (item,) = items
            assert item["backup_id"] == "first" and item["tables"] == [table]
        else:
            # Admission alone cannot publish a backup without owner seals.
            assert items == []
        assert not admission.replayed


@backups.both_replication_backends
@pytest.mark.parametrize("metadata_transport_fault", ["all"], indirect=True)
def test_catalog_mutations_do_not_wait_for_diagnostic_status(
    stalled_discovery_backup_cluster,
):
    cluster = stalled_discovery_backup_cluster
    # All diagnostic status requests remain stalled beyond the mutation budget.
    # The compact topology route and actual mutations continue serving normally.
    for index in range(3):
        response = requests.post(
            cluster.data_api_urls[0] + f"/databases/compact_discovery_{index}",
            json={},
            timeout=15,
        )
        assert response.ok, (response.status_code, response.text)


@backups.both_replication_backends
@pytest.mark.parametrize(
    "metadata_transport_fault,confirmed",
    [
        pytest.param("create_reply", True, id="create_reply"),
        pytest.param("create_unconfirmed", False, id="create_unconfirmed"),
    ],
    indirect=["metadata_transport_fault"],
)
def test_create_commit_lost_reply_is_observed_without_redelivery(
    metadata_transport_fault, three_by_three_backup_cluster, replicated_api, confirmed
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, blocked, replies = metadata_transport_fault
    api = replicated_api
    table = "create_lost_reply"
    enabled.set()
    # Issue exactly one request. The gateway can prove the outcome with the
    # private storage name that it generated before proposing the mutation.
    response = api._request("POST", f"/tables/{table}", {"num_shards": 1})
    assert dropped.is_set(), (response.status_code, response.text, cluster.debug_logs())
    if confirmed:
        assert response.status_code in (200, 201, 202), response.text
    else:
        assert blocked.is_set(), response.text
        assert_catalog_outcome(response, "unknown-v1")
        enabled.clear()
    receipt = replies[0]
    assert not receipt.replayed
    resource = receipt.success["resource"]
    assert resource["name"] == table
    assert resource["storage_name"] == receipt.mutation["mutate"]["physical_name"]
    assert resource["id"] > 0
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert topology and topology[0] == resource["id"], cluster.debug_logs()
    lost = cluster.metadata_admin_urls.index(receipt.upstream)
    survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != lost)
    cluster.restart_cold_majority(metadata=True, voters=survivors)
    assert wait_until(
        lambda: cluster.refresh_table_identity(table, api.s), timeout_s=60
    )
    assert cluster.table_ids[table] == resource["id"]
    assert api._request("GET", f"/tables/{table}").status_code == 200
    assert not receipt.replayed


@backups.both_replication_backends
@pytest.mark.parametrize("metadata_transport_fault", ["drop_reply"], indirect=True)
def test_lost_drop_reply_cannot_retire_a_same_name_successor(
    metadata_transport_fault, three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, _, replies = metadata_transport_fault
    api = replicated_api
    table = "drop_lost_reply"
    api.create_table(table, num_shards=1)
    initial = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert initial, cluster.debug_logs()
    enabled.set()
    response = api._request("DELETE", f"/tables/{table}")
    assert dropped.is_set(), (response.status_code, response.text, cluster.debug_logs())
    assert_catalog_outcome(response, "unknown-v1")
    original = replies[0]
    assert not original.replayed
    assert original.success["table_id"] == initial[0]
    assert original.mutation.get("expected_table_id") == initial[0], original
    assert original.mutation["protocol_version"] == 4

    def absent():
        status = api._request("GET", f"/tables/{table}").status_code
        assert status in (200, 404, 503, 504), status
        return status == 404

    assert wait_until(absent, timeout_s=30), cluster.debug_logs()
    api.create_table(table, num_shards=1)
    assert wait_until(
        lambda: (
            cluster.refresh_table_identity(table, api.s)
            and cluster.table_ids[table] != initial[0]
        ),
        timeout_s=30,
    )
    replacement = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert replacement and replacement[0] != initial[0], cluster.debug_logs()

    # Physical names can change too. Exercise the ID guard against an
    # existing name, and the two restore guards against a matching ID.
    def replacement_name():
        return next(
            (
                record["name"]
                for snapshot in cluster.metadata_snapshots()
                if snapshot is not None
                for record in snapshot["tables"]
                if int(record["table_id"]) == replacement[0]
            ),
            None,
        )

    current = wait_until(replacement_name, timeout_s=30)
    assert current, cluster.debug_logs()
    wrong_id = {**original.mutation, "table_name": current}
    same_id = {**wrong_id, "expected_table_id": replacement[0]}
    stale = [original.mutation, wrong_id]
    for kind in ("catalog", "transition"):
        stale.append({**same_id, "creation_fence": {kind: (1 << 63) - 1}})

    # A preflight refusal from a non-owner is insufficient evidence.
    def rejected(mutation):
        for voter, origin in enumerate(cluster.metadata_admin_urls):
            if cluster.metadata_procs[voter].poll() is not None:
                continue
            result = requests.post(
                origin + TABLE_MUTATION,
                json=mutation,
                headers={
                    **internal_service_headers(),
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=7,
            )
            outcome = result.headers.get("X-Antfly-Raft-Mutation-Outcome")
            assert outcome == "not-proposed-v1", (outcome, result.text)
            if result.status_code == 503:
                continue
            assert result.status_code == 409, result.text
            assert (
                result.headers.get("X-Antfly-Table-Mutation-Error")
                == "table-generation-changed-v1"
            )
            return True
        return False

    for mutation in stale:
        assert wait_until(lambda mutation=mutation: rejected(mutation), timeout_s=30), (
            cluster.debug_logs()
        )
    # Recover without the server that returned the lost receipt. Its
    # in-memory request history cannot protect the successor on this quorum.
    stopped = cluster.metadata_admin_urls.index(original.upstream)
    survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != stopped)
    cluster.restart_cold_majority(metadata=True, voters=survivors)
    for mutation in stale:
        assert wait_until(lambda mutation=mutation: rejected(mutation), timeout_s=60), (
            cluster.debug_logs()
        )
    assert wait_until(
        lambda: cluster.refresh_table_identity(table, api.s), timeout_s=60
    )
    assert cluster.table_ids[table] == replacement[0]
    cluster.assert_processes_alive(offline_metadata=stopped)
    assert not original.replayed


@backups.both_replication_backends
@pytest.mark.parametrize(
    "metadata_transport_fault", ["schema_reply", "schema_rediscovery"], indirect=True
)
def test_schema_commit_lost_reply_is_observed_without_redelivery(
    metadata_transport_fault, three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, _, replies = metadata_transport_fault
    table = "schema_lost_reply"
    api = replicated_api
    api.create_table(table, num_shards=1)
    assert wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1),
        timeout_s=90,
    ), cluster.debug_logs()
    # Prime the issuing gateway's cached descriptor before the write.
    assert api.get_table(table)["schema"].get("version", 0) == 0
    schema = {
        "document_schemas": {
            "default": {
                "schema": {
                    "type": "object",
                    "properties": {"title": {"type": "string"}},
                }
            }
        }
    }
    enabled.set()
    response = api._request("PUT", f"/tables/{table}/schema", schema)
    assert dropped.is_set(), (response.status_code, response.text, cluster.debug_logs())
    assert_catalog_outcome(response, "unknown-v1")
    assert replies[0].success["version"] == 1

    def observed_schema(base):
        observer = type(api)(api.s, base, None)

        def read():
            result = observer._request("GET", f"/tables/{table}")
            if result.status_code in (503, 504):
                return None
            assert result.ok, (result.status_code, result.text, cluster.debug_logs())
            current = result.json()["schema"]
            version = current.get("version", 0)
            if version == 0:
                return None
            assert version == 1, current
            properties = current["document_schemas"]["default"]["schema"]["properties"]
            assert properties["title"]["type"] == "string"
            return current

        current = wait_until(read, timeout_s=30)
        assert current, cluster.debug_logs()
        return current

    committed = observed_schema(cluster.data_api_urls[0])
    # Recover without the metadata voter that replied or any warm gateway
    # cache. Only reads are allowed after the ambiguous public response.
    stopped = cluster.metadata_admin_urls.index(replies[0].upstream)
    survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != stopped)
    cluster.restart_cold_majority(metadata=True, voters=survivors)
    cluster.restart_cold_majority(metadata=False, voters=(1, 2))
    for voter in (1, 2):
        assert observed_schema(cluster.data_api_urls[voter]) == committed
    assert not replies[0].replayed


def _recover_prepared_catalog_reply(cluster, original):
    stopped = cluster.metadata_admin_urls.index(original.upstream)
    survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != stopped)
    cluster.restart_cold_majority(metadata=True, voters=survivors)
    cluster.assert_processes_alive(offline_metadata=stopped)

    lookup = json.dumps({"sql_prepared_outcome": original.mutation}).encode()

    def recovered_outcome():
        for voter in survivors:
            try:
                reply = requests.post(
                    cluster.metadata_admin_urls[voter] + "/internal/v1/system-catalog",
                    data=lookup,
                    headers={
                        **internal_service_headers(),
                        **setting_authority_header(lookup, "admin"),
                        "Content-Type": "application/json",
                        "X-Antfly-Raft-Mutation-Remaining-Ms": "4000",
                        "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                        "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                    },
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                continue
            if reply.status_code in (
                503,
                504,
            ) or backups._is_metadata_not_leader_response(reply):
                continue
            assert reply.status_code == 200, reply.text
            return reply.json()
        return None

    recovered = wait_until(recovered_outcome, timeout_s=30, interval_s=0.25)
    assert recovered == {"success": original.success}, cluster.debug_logs()


@backups.both_replication_backends
@pytest.mark.parametrize(
    "metadata_transport_fault", ["prepared_handoff_reply"], indirect=True
)
def test_dag_commit_recovers_lost_metadata_handoff_reply(
    metadata_transport_fault, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, exact_outcome, committed_reply = metadata_transport_fault
    table = "dag_catalog_handoff_reply"
    url = cluster.data_api_urls[0]
    cluster._enroll_store_roots()
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _add_taxonomy_to_hosted_table(cluster, session, url, table)
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {"source": {"parents": ["target"]}, "target": {}}
        )
        enabled.set()
        response = session.post(
            f"{url}/tables/{table}/batch",
            json={"inserts": {"source": {"parents": ["target", "leaf"]}, "leaf": {}}},
            timeout=30,
        )
        assert wait_until(dropped.is_set, timeout_s=30), (
            response.status_code,
            response.text,
            cluster.debug_logs(),
        )
        assert response.status_code in (201, 202), (response.text, cluster.debug_logs())
        expected_status = (
            "committed" if response.status_code == 201 else "committed_pending"
        )
        assert response.json()["status"] == expected_status, response.text
        assert wait_until(exact_outcome.is_set, timeout_s=30), cluster.debug_logs()
        (original,) = committed_reply
        assert not original.replayed, original.mutation
        _recover_prepared_catalog_reply(cluster, original)

        cluster.restart_cold_majority(metadata=False)

        def row(observer, key):
            response = session.get(
                f"{observer}/tables/{table}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=10,
            )
            if response.status_code in (503, 504):
                return None
            assert response.status_code == 200, response.text
            return response.json()

        for observer in cluster.data_api_urls[1:]:
            for key, expected in {
                "source": {"parents": ["target", "leaf"]},
                "leaf": {},
            }.items():
                assert (
                    wait_until(
                        partial(row, observer, key),
                        timeout_s=30,
                        interval_s=0.25,
                        ready_when=lambda value: value is not None,
                    )
                    == expected
                ), cluster.debug_logs()


@backups.both_replication_backends
@pytest.mark.parametrize(
    ("metadata_transport_fault", "outcome"),
    [
        pytest.param("prepared_abort_reply", "graph_cycle", id="abort"),
        pytest.param(
            "prepared_abort_unconfirmed",
            "transaction_outcome_unknown",
            id="unconfirmed-abort",
        ),
    ],
    indirect=["metadata_transport_fault"],
)
def test_dag_abort_recovers_lost_metadata_reply(
    metadata_transport_fault, three_by_three_backup_cluster, outcome
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, exact_outcome, committed_reply = metadata_transport_fault
    table = "dag_catalog_abort_reply"
    url = cluster.data_api_urls[0]
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _add_taxonomy_to_hosted_table(cluster, session, url, table)
        rows = {"source": {"parents": ["target"]}, "target": {}}
        backups._seed_cluster_docs_when_writable(cluster, session, table, rows)
        # The reverse edge would introduce a cycle. The independent leaf
        # lets us check that the entire mutation stayed invisible.
        inserts = {"target": {"parents": ["source"]}, "leaf": {}}
        expected_rows = {**rows, "leaf": None}
        enabled.set()
        response = session.post(
            f"{url}/tables/{table}/batch",
            json={"inserts": inserts},
            timeout=30,
        )
        assert dropped.is_set(), (
            response.status_code,
            response.text,
            cluster.debug_logs(),
        )
        assert_catalog_outcome(response, outcome)
        assert exact_outcome.is_set(), (
            "the coordinator must seek the exact catalog outcome"
        )
        (original,) = committed_reply
        assert not original.replayed, original.mutation
        _recover_prepared_catalog_reply(cluster, original)

        cluster.restart_cold_majority(metadata=False)

        def row(observer, key):
            response = session.get(
                f"{observer}/tables/{table}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=10,
            )
            if response.status_code in (503, 504):
                return None
            return response

        for observer in cluster.data_api_urls[1:]:
            for key, expected in expected_rows.items():
                observed = wait_until(
                    partial(row, observer, key),
                    timeout_s=30,
                    interval_s=0.25,
                    ready_when=lambda value: value is not None,
                )
                assert observed is not None, cluster.debug_logs()
                assert observed.status_code == (404 if expected is None else 200), (
                    observed.text
                )
                if expected is not None:
                    assert observed.json() == expected, observed.text


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [backups._quepaxa_backend()], indirect=True
)
def test_sequence_prepare_reuses_durable_decoder_without_a_metadata_quorum(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    with requests.Session() as session:
        execute_distributed_sql(
            cluster,
            session,
            cluster.data_api_urls[0],
            "CREATE SEQUENCE warmup",
            reprepare_sequence=True,
        )

        diagnostics = (
            cluster.metadata_admin_urls[0] + "/internal/v1/catalog/journal-counters"
        )
        assert session.get(diagnostics, timeout=5).status_code == 403

        def local_commits():
            response = session.get(
                diagnostics, headers=internal_service_headers(), timeout=5
            )
            response.raise_for_status()
            report = response.json()
            assert report["version"] == 1 and report["node"] == 1
            return report["system_catalog"]["committed"]

        initial_commits = local_commits()

        def catalog(voter, operation, payload=None):
            body = json.dumps({operation: payload or {}}).encode()
            return session.post(
                cluster.metadata_admin_urls[voter] + "/internal/v1/system-catalog",
                data=body,
                headers={
                    **internal_service_headers(),
                    **setting_authority_header(body, "admin"),
                    "Content-Type": "application/json",
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "4000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=6,
            )

        prepare = "sql_sequence_prepare"
        snapshot = "sql_sequence_snapshot"
        pending = {"targets": [{"table": "without_quorum"}]}
        prepared = catalog(0, prepare)
        assert prepared.ok and prepared.json() is None, prepared.text
        before = catalog(0, snapshot, pending)
        before.raise_for_status()
        decoder_header = "X-Antfly-Sql-Sequence-Decoder"
        assert before.headers.get(decoder_header) == "1"
        cut = before.json()
        entry = cut["entries"][0]
        assert entry["value"] == {"absent": {}}
        mutation = {
            "admission": {"nonce": "isolated-create!", "head": cut["head"]},
            "target": entry["target"],
            "namespace_id": entry["namespace_id"],
            "incarnation": cut["incarnation"],
            "operation": {"create": {"options": {}}},
        }

        for process in cluster.metadata_procs[1:]:
            process.kill()
        for process in cluster.metadata_procs[1:]:
            process.wait(timeout=10)

        prepared = catalog(0, prepare)
        assert prepared.ok and prepared.json() is None, prepared.text
        unavailable = catalog(0, "sql_sequence_mutate", mutation)
        assert unavailable.status_code in (503, 504), unavailable.text
        catalog_unavailable = catalog(0, snapshot, pending)
        assert catalog_unavailable.status_code in (503, 504), catalog_unavailable.text
        assert decoder_header not in catalog_unavailable.headers
        assert local_commits() == initial_commits

        cluster.restart_crashed_node(metadata=True, index=1)
        after = catalog(0, snapshot, pending)
        after.raise_for_status()
        assert after.headers.get(decoder_header) == "1"
        assert after.json()["entries"][0]["value"] == {"absent": {}}
        admitted = catalog(0, "sql_sequence_mutate", mutation)
        admitted.raise_for_status()
        assert admitted.json()["success"]["identity"]["id"] > 0
        assert local_commits() == initial_commits + 1


def test_sequence_reprepare_requires_an_idle_catalog_conflict_without_a_receipt():
    refused = {
        "code": "40001",
        "message": (
            "The table or policy definition changed before the statement could complete. "
            "Prepare the statement again against the current schema and policies."
        ),
        "transaction_status": "idle",
        "retryable": True,
    }
    assert retryable_catalog_rebind(refused)
    for change in (
        {"code": "40003"},
        {"message": "The retained read snapshot is no longer available."},
        {"retryable": False},
        {"transaction_status": "active"},
        {"transaction_id": "opaque"},
        {"catalog_receipt": {"state": "unknown"}},
        {"ddl_receipt": {}},
        {"admission_outcome": "accepted"},
        {"mutation_outcome": "committed_pending"},
        {"rows_affected": 0},
    ):
        assert not retryable_catalog_rebind(refused | change)


@backups.both_replication_backends
@pytest.mark.parametrize("metadata_transport_fault", ["sequence_reply"], indirect=True)
def test_sequence_receipt_recovers_lost_reply_on_cold_metadata_quorum(
    metadata_transport_fault, three_by_three_backup_cluster
):
    _recover_cold_catalog_reply(
        three_by_three_backup_cluster,
        metadata_transport_fault,
        "sequence",
        "CREATE SEQUENCE {} START 91",
    )


@backups.both_replication_backends
@pytest.mark.parametrize(
    "metadata_transport_fault,kind,template",
    [
        pytest.param("role_reply", "authorization", "CREATE ROLE {}", id="role_reply"),
        pytest.param(
            "type_reply", "type", "CREATE TYPE {} AS ENUM ('a','b')", id="type_reply"
        ),
    ],
    indirect=["metadata_transport_fault"],
)
def test_journaled_ddl_recovers_lost_reply_on_cold_metadata_quorum(
    metadata_transport_fault, three_by_three_backup_cluster, kind, template
):
    _recover_cold_catalog_reply(
        three_by_three_backup_cluster, metadata_transport_fault, kind, template
    )


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize(
    "metadata_transport_fault,proven",
    [
        pytest.param("label_denied", True, id="denied"),
        pytest.param("label_unproven", False, id="unproven"),
    ],
    indirect=["metadata_transport_fault"],
)
def test_label_decoder_refusal_requires_owner_proof(
    metadata_transport_fault, proven, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    enabled, refused, observed, attempts = metadata_transport_fault
    writer = cluster.data_api_urls[0]
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        execute_distributed_sql(cluster, session, writer, "CREATE SCHEMA label_gate")
        enabled.set()
        response = session.post(
            writer + "/sql",
            json={
                "statement": "SECURITY LABEL FOR antfly ON SCHEMA label_gate IS 'internal'"
            },
            timeout=30,
            allow_redirects=False,
        )
        assert refused.is_set() and attempts == ["label_gate"], attempts
        if proven:
            assert_catalog_outcome(response, "ddl_decoder_unavailable")
            assert not observed.is_set()
        else:
            pending = assert_unknown_ddl(response)["catalog_receipt"]
            assert pending["name"] == "label_gate" and pending["operation"] == "alter"
            assert observed.is_set()


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("metadata_transport_fault", ["label_reply"], indirect=True)
def test_schema_label_recovers_lost_reply_on_cold_metadata_quorum(
    metadata_transport_fault, three_by_three_backup_cluster
):
    _recover_cold_catalog_reply(
        three_by_three_backup_cluster,
        metadata_transport_fault,
        "namespace",
        "SECURITY LABEL FOR antfly ON SCHEMA {} IS 'internal'",
    )


@_cold_routine_backends
@pytest.mark.parametrize(
    "metadata_transport_fault,kind,template",
    [
        pytest.param(
            "routine_reply",
            "function",
            "CREATE FUNCTION {}(jsonb) RETURNS text LANGUAGE sql AS $$SELECT $1->>'kind'$$",
            id="routine_reply",
        ),
        pytest.param(
            "cast_reply",
            "cast",
            "CREATE CAST {} WITH FUNCTION lost_cast_text(jsonb) AS ASSIGNMENT",
            id="cast_reply",
        ),
    ],
    indirect=["metadata_transport_fault"],
)
def test_ranked_ddl_recovers_lost_reply_on_cold_metadata_quorum(
    metadata_transport_fault, three_by_three_backup_cluster, kind, template
):
    _recover_cold_catalog_reply(
        three_by_three_backup_cluster, metadata_transport_fault, kind, template
    )


def _recover_cold_catalog_reply(cluster, fault, kind, template):
    enabled, dropped, exact_outcome, committed_reply = fault
    writer, observer = cluster.data_api_urls[:2]
    sequence = kind == "sequence"
    name = "(jsonb AS text)" if kind == "cast" else f"catalog_{kind}_lost_reply"
    warmup = (
        "CREATE FUNCTION lost_cast_text(jsonb) RETURNS text LANGUAGE sql AS $$SELECT $1->>'kind'$$"
        if kind == "cast"
        else template.format("warmup")
    )
    next_name = "after_lost_reply"
    with requests.Session() as session:
        if kind == "namespace":
            session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            for schema in ("warmup", name, next_name):
                execute_distributed_sql(
                    cluster, session, writer, f"CREATE SCHEMA {schema}"
                )
        execute_distributed_sql(
            cluster,
            session,
            writer,
            warmup,
            reprepare_sequence=sequence,
        )
        enabled.set()
        response = session.post(
            writer + "/sql",
            json={"statement": template.format(name)},
            timeout=30,
        )
        assert dropped.is_set() and exact_outcome.is_set(), (
            response.status_code,
            response.text,
            cluster.debug_logs(),
        )
        assert response.status_code == 409, response.text
        result = (
            assert_unknown_ddl(response) if kind == "namespace" else response.json()
        )
        unknown = result["catalog_receipt"]
        if kind == "namespace":
            assert unknown["operation"] == "alter"
        assert unknown["kind"] == kind
        assert unknown["name"] == name and unknown["state"] == "unknown"
        (original,) = committed_reply
        if sequence:
            # Warmup activated this membership. Neither engine should need a
            # separate sequence prepare between the snapshot and lost reply.
            assert not original.decoder_prepared
        assert not original.replayed

        stopped = cluster.metadata_admin_urls.index(original.upstream)
        survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != stopped)
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.assert_processes_alive(offline_metadata=stopped)
        recovered = _committed_sql_catalog_receipt(
            cluster, session, observer, unknown["recovery_token"]
        )
        assert recovered["recovery_token"] == unknown["recovery_token"]
        assert recovered["name"] == name
        assert int(recovered["object_id"]) == original.success["identity"]["id"]
        assert (
            int(recovered["generation"]) == original.success["identity"]["generation"]
        )
        assert int(recovered["catalog_revision"]) == original.success["revision"]
        assert not original.replayed
        enabled.clear()
        if kind == "cast":
            # Cast names identify a type pair. Reuse it with a new identity.
            execute_distributed_sql(cluster, session, observer, f"DROP CAST {name}")
            next_name = name
        fresh = execute_distributed_sql(
            cluster,
            session,
            observer,
            template.format(next_name),
            reprepare_sequence=sequence,
        )["catalog_receipt"]
        assert (
            fresh["state"] == "committed"
            and fresh["object_id"] != recovered["object_id"]
        )
        saved = _committed_sql_catalog_receipt(
            cluster, session, writer, unknown["recovery_token"]
        )
        for field in ("kind", "name", "object_id", "generation", "catalog_revision"):
            assert saved[field] == recovered[field]
        assert not original.replayed
