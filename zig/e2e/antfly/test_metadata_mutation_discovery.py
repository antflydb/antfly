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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
import test_backup_restore as backups
from conftest import internal_service_headers, setting_authority_header
from helpers import wait_until
from test_graph import _add_taxonomy_to_hosted_table
from test_system_catalog import (
    _committed_sql_catalog_receipt,
    _execute_distributed_sql,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
LOST_REPLY_SEQUENCE = "catalog_sequence_lost_reply"


@dataclass
class CatalogReply:
    upstream: str
    mutation: dict
    success: dict
    replayed: bool = False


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
    drop_handoff = mode == "prepared_handoff_reply"
    drop_sequence = mode == "sequence_reply"
    committed_reply = []
    exact_outcome = threading.Event()
    fault_path = "/metadata/v1/status" if stall_all else "/metadata/v1/runtime-topology"

    class Proxy(BaseHTTPRequestHandler):
        def forward(self):
            with fault_lock:
                stall = (
                    enabled.is_set()
                    and not (drop_handoff or drop_sequence)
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
                and not drop_sequence
                and self.path.startswith("/internal/v2/catalog/")
            ):
                time.sleep(0.05)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            call = (
                json.loads(body)
                if (drop_handoff or drop_sequence)
                and enabled.is_set()
                and self.command == "POST"
                and self.path == "/internal/v1/system-catalog"
                else {}
            )
            sequence = call.get("sql_sequence_mutate", {})
            target_create = sequence.get("target", {}).get(
                "table"
            ) == LOST_REPLY_SEQUENCE and "create" in sequence.get("operation", {})
            with fault_lock:
                if committed_reply and target_create:
                    committed_reply[0].replayed = True
                block_outcome = (
                    drop_sequence
                    and bool(committed_reply)
                    and call.get("sql_sequence_outcome") == committed_reply[0].mutation
                )
            if block_outcome:
                # Make the initiating API return the recovery token. Another
                # gateway can use it once the surviving voters are cold-open.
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
                if call and response.ok:
                    with fault_lock:
                        if drop_sequence and target_create and not committed_reply:
                            success = (response.json() or {}).get("success")
                            if success is not None:
                                committed_reply.append(
                                    CatalogReply(
                                        self.server.upstream, sequence, success
                                    )
                                )
                                observed.set()
                                self.close_connection = True
                                return
                        mutation = call.get("sql_prepared_mutate", {})
                        advance = mutation.get("operation", {}).get("advance", {})
                        if (
                            drop_handoff
                            and not committed_reply
                            and "handoff" in advance.get("action", {})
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
                            drop_handoff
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

    def command_with_metadata_proxy(cluster, index):
        command = original_command(cluster, index)
        if index != 0:
            return command
        # Wrap every configured route so leader affinity cannot bypass the
        # fault. By default stall the first topology request after activation;
        # the all variant stalls every diagnostic status request.
        endpoints = {}
        for upstream in cluster.metadata_admin_urls:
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


def test_backup_restore_discovers_leader_past_stalled_topology(
    stalled_discovery_backup_cluster, metadata_transport_fault
):
    backups.test_three_by_three_cluster_backup_restore_through_metadata_public_api(
        stalled_discovery_backup_cluster
    )
    assert metadata_transport_fault[1].is_set()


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
    "metadata_transport_fault", ["prepared_handoff_reply"], indirect=True
)
def test_dag_commit_recovers_lost_metadata_handoff_reply(
    metadata_transport_fault, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, exact_outcome, committed_reply = metadata_transport_fault
    table = "dag_catalog_handoff_reply"
    url = cluster.data_api_urls[0]
    with requests.Session() as session:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {"source": {"parents": ["target"]}, "target": {}}
        )
        _add_taxonomy_to_hosted_table(cluster, session, url, table)
        enabled.set()
        response = session.post(
            f"{url}/tables/{table}/batch",
            json={"inserts": {"source": {"parents": ["target", "leaf"]}, "leaf": {}}},
            timeout=30,
        )
        assert dropped.is_set(), (
            response.status_code,
            response.text,
            cluster.debug_logs(),
        )
        assert (
            response.status_code == 201 and response.json()["status"] == "committed"
        ), (response.status_code, response.text, cluster.debug_logs())
        assert exact_outcome.is_set(), (
            "the coordinator must read the exact handoff outcome"
        )
        (original,) = committed_reply
        stopped = cluster.metadata_admin_urls.index(original.upstream)
        survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != stopped)
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.assert_processes_alive(offline_metadata=stopped)

        lookup = json.dumps({"sql_prepared_outcome": original.mutation}).encode()

        def recovered_handoff():
            for voter in survivors:
                try:
                    reply = session.post(
                        cluster.metadata_admin_urls[voter]
                        + "/internal/v1/system-catalog",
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

        recovered = wait_until(recovered_handoff, timeout_s=30, interval_s=0.25)
        assert recovered == {"success": original.success}, cluster.debug_logs()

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
                        lambda: row(observer, key),
                        timeout_s=30,
                        interval_s=0.25,
                        ready_when=lambda value: value is not None,
                    )
                    == expected
                ), cluster.debug_logs()


@backups.both_replication_backends
@pytest.mark.parametrize("metadata_transport_fault", ["sequence_reply"], indirect=True)
def test_sequence_receipt_recovers_lost_reply_on_cold_metadata_quorum(
    metadata_transport_fault, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    enabled, dropped, exact_outcome, sequence_reply = metadata_transport_fault
    writer, observer = cluster.data_api_urls[:2]
    with requests.Session() as session:
        _execute_distributed_sql(cluster, session, writer, "CREATE SEQUENCE warmup")
        enabled.set()
        response = session.post(
            writer + "/sql",
            json={"statement": f"CREATE SEQUENCE {LOST_REPLY_SEQUENCE} START 91"},
            timeout=30,
        )
        assert dropped.is_set() and exact_outcome.is_set(), (
            response.status_code,
            response.text,
            cluster.debug_logs(),
        )
        assert response.status_code == 409, response.text
        unknown = response.json()["catalog_receipt"]
        assert unknown["name"] == LOST_REPLY_SEQUENCE and unknown["state"] == "unknown"
        (original,) = sequence_reply
        assert not original.replayed

        stopped = cluster.metadata_admin_urls.index(original.upstream)
        survivors = tuple(i for i in range(len(cluster.metadata_procs)) if i != stopped)
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.assert_processes_alive(offline_metadata=stopped)
        recovered = _committed_sql_catalog_receipt(
            cluster, session, observer, unknown["recovery_token"]
        )
        assert recovered["recovery_token"] == unknown["recovery_token"]
        assert recovered["name"] == LOST_REPLY_SEQUENCE
        assert int(recovered["object_id"]) == original.success["identity"]["id"]
        assert (
            int(recovered["generation"]) == original.success["identity"]["generation"]
        )
        assert int(recovered["catalog_revision"]) == original.success["revision"]
        fresh = _execute_distributed_sql(
            cluster, session, observer, "CREATE SEQUENCE after_lost_reply"
        )["catalog_receipt"]
        assert (
            fresh["state"] == "committed"
            and fresh["object_id"] != recovered["object_id"]
        )
        assert not original.replayed
