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

"""Exercise SQL boot controls across a real ML-DSA enrollment."""

import json
import os
import re
import signal
import subprocess
import time

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    StatefulAntflyServer,
    internal_service_headers,
    resolve_binary_path,
    setting_authority_header,
)
from helpers import wait_until


def _close_cleanly(server):
    process = server.proc
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=30) == 0, server.debug_logs()
    server.pause()


def _metadata_runs(server):
    # Standalone's local catalog has no metadata admin listener. Inspect only
    # the stopped, single-root fixture to obtain its public cluster identity.
    assert server.proc is None
    for path in (server.root / "metadata").rglob("*.tbl"):
        yield path.read_bytes()


def _sql(server, statement):
    deadline = time.monotonic() + 30
    while True:
        response = requests.post(
            server.api_url + "/sql",
            json={"statement": statement},
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=30,
        )
        result = response.json()
        read = statement.startswith("SELECT ") and result.get("code") in {
            "40001",
            "53300",
            "55000",
        }
        # A new reporter can precede catalog publication. Require explicit
        # non-admission before repeating DDL and never replay writes.
        rejected = (
            statement.startswith("CREATE UNLOGGED TABLE ")
            and result.get("code") == "53300"
            and result.get("retryable") is True
            and result.get("transaction_status") == "idle"
            and not result.get("ddl_receipt")
            and not result.get("mutation_outcome")
            and result.get("message", "").startswith(
                "The relation catalog publication is not ready to authorize "
                "this DDL. No schema change was admitted."
            )
        )
        if (
            response.status_code == 503
            and (read or rejected)
            and time.monotonic() < deadline
        ):
            time.sleep(0.1)
            continue
        assert response.status_code in (200, 202), (
            statement,
            result,
            server.debug_logs(),
        )
        return result


def _proof(server, incarnation, node, action):
    return json.loads(
        subprocess.check_output(
            [
                server.binary,
                "internal",
                "store-root",
                action,
                "--replica-root-dir",
                str(server.replica_root),
                "--metadata-incarnation",
                incarnation,
                "--node-id",
                str(node),
                "--store-id",
                str(node),
            ],
            timeout=15,
        )
    )


@pytest.mark.e2e_resource("antfly_process")
def test_sql_boot_preserves_enrolled_verifier_across_restart_and_crash():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    try:
        _sql(server, "CREATE UNLOGGED TABLE legacy_image (id BIGINT PRIMARY KEY)")
        _sql(server, "INSERT INTO legacy_image VALUES (5)")
        _close_cleanly(server)
        incarnations = {
            match.decode()
            for run in _metadata_runs(server)
            for match in re.findall(
                rb'"metadata_incarnation":"([a-f0-9]{32})","node_id":1,"store_id":1,',
                run,
            )
        }
        (incarnation,) = incarnations
        proof = _proof(server, incarnation, 1, "prepare-pq-enrollment")
        assert proof["identity"]["pq_key_id"]
        server.resume()
        assert _sql(server, "SELECT id FROM legacy_image")["rows"] == [["5"]]
        enrolled = requests.post(
            server.api_url + "/store-roots/enroll", json=proof, auth=auth, timeout=15
        )
        enrolled.raise_for_status()
        assert enrolled.json() == proof["identity"]
        _sql(server, "CREATE UNLOGGED TABLE hybrid_image (id BIGINT PRIMARY KEY)")
        _sql(server, "INSERT INTO hybrid_image VALUES (6)")
        _close_cleanly(server)

        server.resume()
        # Confirm the exact administrator pin survived the new reporter.
        status = requests.post(
            server.api_url + "/store-roots/enrollment-status",
            json=proof["identity"],
            auth=auth,
            timeout=15,
        )
        status.raise_for_status()
        assert status.json() == proof["identity"]
        assert _sql(server, "SELECT id FROM legacy_image")["rows"] == [["5"]]
        assert _sql(server, "SELECT id FROM hybrid_image")["rows"] == [["6"]]
        server.pause(crash=True)
        server.resume()
        assert _sql(server, "SELECT id FROM legacy_image")["rows"] == []
        assert _sql(server, "SELECT id FROM hybrid_image")["rows"] == []

        # A new physical root must not inherit the retained enrollment.
        _close_cleanly(server)
        replacement = StandaloneAntflyServer(binary, "127.0.0.1", 0)
        try:
            _close_cleanly(replacement)
            server.replica_root.rename(server.root / "original-replicas")
            replacement.replica_root.rename(server.replica_root)
        finally:
            replacement.stop()
        with pytest.raises(RuntimeError, match="StoreRootEnrollmentChanged"):
            server.resume()
    finally:
        server.stop()


def _boot_observation(server, table_id=None):
    query = {"node": 2}
    if table_id is not None:
        query["binding_table"] = table_id
    body = json.dumps({"sql_relation_boot_read": query}).encode()
    response = requests.post(
        server.metadata_admin_url + "/internal/v1/system-catalog",
        data=body,
        headers={
            **internal_service_headers(),
            **setting_authority_header(body, "admin"),
            "Content-Type": "application/json",
            "X-Antfly-Raft-Mutation-Remaining-Ms": "3000",
            "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
            "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
        },
        timeout=4,
    )
    if response.status_code in (409, 503, 504):
        return None
    response.raise_for_status()
    return response.json()


@pytest.mark.e2e_resource("antfly_process")
def test_raft_sql_boot_claim_and_clean_adoption_after_pq_enrollment():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StatefulAntflyServer(binary, "127.0.0.1", 0, auth_enabled=True)
    try:
        status = requests.get(
            server.metadata_admin_url + "/metadata/v1/status", timeout=5
        )
        status.raise_for_status()
        incarnation = status.json()["metadata_incarnation"]
        for action in ("proof", "prepare-pq-enrollment"):
            proof = _proof(server, incarnation, 2, action)
            enrolled = requests.post(
                server.api_url + "/store-roots/enroll",
                json=proof,
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=15,
            )
            enrolled.raise_for_status()
            assert enrolled.json() == proof["identity"]
        key_id = proof["identity"]["pq_key_id"]

        def ready():
            observed = _boot_observation(server)
            if not observed or not observed["registration_current"]:
                return None
            record = observed["record"]
            if record["phase"] != "ready":
                return None
            assert bytes(observed["sql_binding_pq_key_id"]).hex() == key_id
            return record

        first = wait_until(ready, timeout_s=30, interval_s=0.2)
        assert first, server.debug_logs()
        created = _sql(
            server, "CREATE UNLOGGED TABLE raft_image (id BIGINT PRIMARY KEY)"
        )
        table_id = int(created["ddl_receipt"]["table_id"])
        assert _sql(server, "INSERT INTO raft_image VALUES (7)")["rows_affected"] == 1
        original = _boot_observation(server, table_id)["initialized"]
        assert original["kind"] == "initialized" and original["version"] == 2
        assert original["boot_generation"] == first["generation"]

        # Observe the signed clean drain on the still-running metadata process.
        server.data_proc.send_signal(signal.SIGTERM)
        assert server.data_proc.wait(timeout=30) == 0, server.debug_logs()
        closed = _boot_observation(server)["record"]
        assert (
            closed["phase"] == "clean" and closed["generation"] == first["generation"]
        )
        server.pause()
        server.resume()

        # The previous reporter is stale. The new one must answer the remote
        # preflight challenge with a signed claim before any boot can advance.
        second = wait_until(ready, timeout_s=30, interval_s=0.2)
        assert second, server.debug_logs()
        assert second["generation"] == first["generation"] + 1
        assert second["instance"] != first["instance"]
        assert not second["unclean_restart"]
        assert _sql(server, "SELECT id FROM raft_image")["rows"] == [["7"]]
        adopted = _boot_observation(server, table_id)["initialized"]
        assert adopted["kind"] == "adopted" and adopted["version"] == 2
        assert adopted["boot_generation"] == second["generation"]
        assert (
            adopted["binding"]["physical_root_incarnation"]
            == original["binding"]["physical_root_incarnation"]
        )
    finally:
        server.stop()
