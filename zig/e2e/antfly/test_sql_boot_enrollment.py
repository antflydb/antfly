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

import base64
import errno
import hashlib
import json
import os
import re
import signal
import subprocess
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

import pytest
import requests
from blake3 import blake3
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    StatefulAntflyServer,
    internal_service_headers,
    raise_if_server_process_exited,
    raise_request_error_with_logs,
    resolve_binary_path,
    setting_authority_header,
)
from helpers import (
    ddl_publication_pending,
    ddl_topology_pending,
    local_address_unavailable,
    wait_until,
)
from store_root_fixture import registered_local_incarnation
from test_backup_restore import _protected_voter, _quepaxa_backend
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture

three_by_three_backup_cluster = _cluster_fixture


def _close_cleanly(server):
    process = server.proc
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=30) == 0, server.debug_logs()
    server.pause()


def _native_shutdown_diagnostics(server):
    # Keep the evidence for this exit even if startup fills the log tail.
    # Only surface the typed shutdown fields, never SQL or proof payloads.
    return re.findall(
        r"native SQL owner proof incomplete stage=\w+ err=\w+|"
        r"native SQL shutdown incomplete stage=\w+ generation=\d+ err=\w+ "
        r"remaining_ms=\d+ admission_closed=\d+ live=\d+ opening=\d+ failed_closes=\d+",
        server.debug_logs(),
    )[-2:]


def _metadata_runs(server):
    # Standalone's local catalog has no metadata admin listener. Inspect only
    # the stopped, single-root fixture to obtain its public cluster identity.
    assert server.proc is None
    for path in (server.root / "metadata").rglob("*.tbl"):
        yield path.read_bytes()


def _single_range_enforced(api, table):
    # The caller owns the bounded convergence wait. A single slow
    # status read supplies no evidence that the range is ready.
    try:
        response = requests.get(
            f"{api}/tables/{table}/constraints/status",
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=5,
        )
    except requests.Timeout:
        return False
    except requests.ConnectionError as err:
        if not local_address_unavailable(err):
            raise
        return False
    if not response.ok:
        return False
    status = response.json()
    ranges = status.get("ranges", [])
    return (
        status.get("state") == "enforced"
        and len(ranges) == 1
        and ranges[0]["state"] == "enforced"
    )


def test_enforcement_poll_needs_positive_evidence_after_timeout(monkeypatch):
    class Status:
        ok = True

        def __init__(self, state):
            self.state = state

        def json(self):
            return {"state": "enforced", "ranges": [{"state": self.state}]}

    no_address = requests.ConnectionError()
    no_address.__cause__ = OSError(errno.EADDRNOTAVAIL, "local port unavailable")
    refused = requests.ConnectionError()
    refused.__cause__ = OSError(errno.ECONNREFUSED, "voter unavailable")
    replies = iter(
        [
            requests.ReadTimeout(),
            no_address,
            Status("installing"),
            Status("enforced"),
            requests.ConnectionError(),
            refused,
        ]
    )

    def read(*args, **kwargs):
        result = next(replies)
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(requests, "get", read)
    assert not _single_range_enforced("http://unused.invalid", "child")
    assert not _single_range_enforced("http://unused.invalid", "child")
    assert not _single_range_enforced("http://unused.invalid", "child")
    assert _single_range_enforced("http://unused.invalid", "child")
    for _ in range(2):
        with pytest.raises(requests.ConnectionError):
            _single_range_enforced("http://unused.invalid", "child")


def _sql(server, statement, *, api_url=None, recovery_probe=False):
    deadline = time.monotonic() + 30
    # Standalone listener readiness permits a 401 on /status. Wait for the
    # first crash-reset SELECT on the same process, never replay a mutation.
    probe = recovery_probe and statement.startswith("SELECT ")
    while True:
        try:
            timeout = 30
            if probe:
                raise_if_server_process_exited(server)
                timeout = deadline - time.monotonic()
                if timeout <= 0:
                    raise requests.Timeout("SQL crash-recovery probe deadline exceeded")
            response = requests.post(
                (api_url or server.api_url) + "/sql",
                json={"statement": statement},
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=timeout,
            )
            if probe:
                raise_if_server_process_exited(server)
            result = response.json()
        except requests.RequestException as err:
            if probe and isinstance(err, requests.ConnectionError):
                raise_if_server_process_exited(server)
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(0.1, remaining))
                    continue
            raise_request_error_with_logs(err, server)
            raise
        read = statement.startswith("SELECT ") and result.get("code") in {
            "40001",
            "53300",
            "55000",
        }
        # A new reporter can precede catalog publication. Require explicit
        # non-admission before repeating DDL and never replay writes.
        rejected = statement.startswith(
            ("CREATE TABLE ", "CREATE UNLOGGED TABLE ", "ALTER TABLE ", "DROP TABLE ")
        ) and (ddl_publication_pending(result) or ddl_topology_pending(result))
        if (
            response.status_code == 503
            and (read or rejected)
            and time.monotonic() < deadline
        ):
            time.sleep(0.1)
            continue
        if response.status_code not in (200, 202):
            # Catalog and DDL receipts can contain recovery tokens.
            receipt = result.get("catalog_receipt") or result.get("ddl_receipt") or {}
            diagnostic = receipt.get("diagnostic") or {}
            raise AssertionError(
                f"{statement} HTTP {response.status_code}, code={result.get('code')}, "
                f"receipt={receipt.get('state')}, diagnostic={diagnostic.get('code')}, "
                f"transaction={result.get('transaction_status')}\n{server.debug_logs()}"
            )
        return result


@pytest.mark.parametrize(
    "field",
    [
        "catalog_receipt",
        "ddl_receipt",
        "mutation_outcome",
        "admission_outcome",
        "transaction_id",
        "status",
        "rows",
        "rows_affected",
        pytest.param(None, id="ambiguous-read-without-receipt"),
    ],
)
@pytest.mark.parametrize(
    "statement",
    [
        "CREATE UNLOGGED TABLE t (id BIGINT PRIMARY KEY)",
        "ALTER TABLE t DROP CONSTRAINT fk",
        "DROP TABLE t",
    ],
)
def test_owner_setup_never_replays_a_ddl_receipt(monkeypatch, field, statement):
    class Server:
        api_url = "http://unused.invalid"

        def debug_logs(self):
            return ""

    class Refused:
        status_code = 503

        def json(self):
            result = {
                "code": "53300",
                "transaction_status": "idle",
                "retryable": True,
            }
            if field is None:
                # A read failure alone does not prove non-admission of CREATE.
                result["message"] = (
                    "A consistent SQL statement read is temporarily unavailable. "
                    "Retry the complete statement after a bounded delay."
                )
            else:
                result["message"] = (
                    "The relation catalog publication is not ready to authorize "
                    "this DDL. No schema change was admitted. Wait for catalog publication, "
                    "then retry the complete DDL."
                )
                result[field] = {"recovery_token": "private-token"}
            return result

    calls = []

    def send(*args, **kwargs):
        assert not calls
        calls.append(1)
        return Refused()

    monkeypatch.setattr(requests, "post", send)
    with pytest.raises(AssertionError, match="HTTP 503") as failure:
        _sql(Server(), statement)
    assert "private-token" not in str(failure.value)
    assert calls == [1]


def test_owner_setup_binds_upgrade_refusal_to_the_exact_idle_diagnostic():
    message = (
        "The metadata cluster is not yet ready for coordinated catalog publication. "
        "No schema change was admitted. Upgrade all metadata voters and learners, "
        "then retry the complete DDL."
    )
    diagnostic = {
        "message": message,
        "code": "53300",
        "retryable": True,
        "transaction_status": "idle",
    }
    assert ddl_topology_pending(diagnostic)
    for change in (
        {"message": message + " Outcome unknown."},
        {"transaction_status": "active"},
        {"transaction_id": "present"},
        {"admission_outcome": "pending"},
        {"mutation_outcome": {}},
        {"ddl_receipt": {}},
        {"catalog_receipt": {}},
        {"retryable": False},
    ):
        assert not ddl_topology_pending(diagnostic | change)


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
def test_raft_hybrid_enrollment_preserves_pq_pin_across_restart():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StatefulAntflyServer(
        binary, "127.0.0.1", 0, auth_enabled=True, enroll_store_root=False
    )

    def submit(body, *, action="enroll"):
        return requests.post(
            server.api_url + "/store-roots/" + action,
            json=body,
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=15,
        )

    def require_pin(expected):
        observed = submit(expected, action="enrollment-status")
        observed.raise_for_status()
        assert observed.json() == expected

    try:
        incarnation = registered_local_incarnation(server)
        proof = _proof(server, incarnation, 2, "proof")
        identity = proof["identity"]
        binding = proof["mldsa87"]
        public = bytes.fromhex(binding["public_key"])
        assert len(public) == 2592
        assert len(bytes.fromhex(binding["signature"])) == 4627
        assert (
            identity["pq_key_id"]
            == hashlib.sha256(b"antfly/root-key/v2/ml-dsa-87" + public).hexdigest()
        )

        def tamper(signature):
            raw = bytearray.fromhex(signature)
            raw[0] ^= 1
            return raw.hex()

        # Validate both signatures on initial admission and on every retry.
        # Dropping the binding or stripping the pin must fail before mutation.
        missing = {key: value for key, value in proof.items() if key != "mldsa87"}
        unpinned = {key: value for key, value in identity.items() if key != "pq_key_id"}
        invalid = (
            missing,
            {**missing, "identity": unpinned},
            {**proof, "identity": unpinned},
            {**proof, "signature": tamper(proof["signature"])},
            {
                **proof,
                "mldsa87": {**binding, "signature": tamper(binding["signature"])},
            },
        )
        for restart in (False, True):
            if restart:
                server.restart()
                require_pin(identity)
            for request in invalid:
                rejected = submit(request)
                assert rejected.status_code == 400, rejected.text
            if restart:
                require_pin(identity)
            enrolled = submit(proof)
            enrolled.raise_for_status()
            assert enrolled.json() == identity
            require_pin(identity)

        # Both CLI spellings must recover the enrolled key after a cold boot.
        for action in ("proof", "prepare-pq-enrollment"):
            retry = _proof(server, incarnation, 2, action)
            assert retry["identity"] == identity
            assert retry["mldsa87"]["public_key"] == binding["public_key"]
            enrolled = submit(retry)
            enrolled.raise_for_status()
            assert enrolled.json() == identity
        server.restart()
        require_pin(identity)
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_standalone_boot_refuses_missing_enrolled_signer():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    try:
        _close_cleanly(server)
        signer = server.replica_root / "root_signing_identity.v2.checkpoint"
        signer.rename(server.root / "withheld-signer")
        # Startup failure tears down this disposable root. Observe the path
        # before cleanup so a replacement key cannot go unnoticed.
        observations = []
        server.on_startup_failed = lambda _: observations.append(signer.exists())
        with pytest.raises(RuntimeError, match="StoreRootEnrollmentChanged"):
            server.resume()
        assert observations == [False]
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_sql_boot_preserves_enrolled_verifier_across_restart_and_crash():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def close_sql_owner():
        _close_cleanly(server)
        # Process exit zero can still mean the native shutdown proof failed.
        assert not _native_shutdown_diagnostics(server)

    def insert(name, value):
        result = _sql(server, f"INSERT INTO {name} VALUES ({value})")
        assert result["rows_affected"] == 1

    try:
        _sql(server, "CREATE UNLOGGED TABLE first_image (id BIGINT PRIMARY KEY)")
        insert("first_image", 5)
        close_sql_owner()
        incarnations = {
            match.decode()
            for run in _metadata_runs(server)
            for match in re.findall(
                rb'"metadata_incarnation":"([a-f0-9]{32})","node_id":1,"store_id":1,',
                run,
            )
        }
        (incarnation,) = incarnations
        assert (server.replica_root / "root_signing_identity.v2.checkpoint").is_file()
        proof = _proof(server, incarnation, 1, "proof")
        assert proof["identity"]["pq_key_id"]

        def check_enrollment():
            # Observe first-boot enrollment without letting the test install it.
            status = requests.post(
                server.api_url + "/store-roots/enrollment-status",
                json=proof["identity"],
                auth=auth,
                timeout=15,
            )
            status.raise_for_status()
            assert status.json() == proof["identity"]

        def clean_restart(first, hybrid):
            close_sql_owner()
            server.resume()
            check_enrollment()
            for name, value in (("first_image", first), ("hybrid_image", hybrid)):
                assert _sql(server, f"SELECT id FROM {name}")["rows"] == [
                    [str(value)]
                ], name

        server.resume()
        assert _sql(server, "SELECT id FROM first_image")["rows"] == [["5"]]
        check_enrollment()
        _sql(server, "CREATE UNLOGGED TABLE hybrid_image (id BIGINT PRIMARY KEY)")
        insert("hybrid_image", 6)
        clean_restart(5, 6)

        process = server.proc
        server.pause(crash=True)
        assert process.returncode == -signal.SIGKILL
        server.resume()
        assert (
            _sql(server, "SELECT id FROM first_image", recovery_probe=True)["rows"]
            == []
        )
        assert _sql(server, "SELECT id FROM hybrid_image")["rows"] == []
        check_enrollment()

        # Prove both replacement images can publish a clean drain on this
        # same root. A second reset or a stale adoption loses the new rows.
        insert("first_image", 15)
        insert("hybrid_image", 16)
        clean_restart(15, 16)

        # A new physical root must not inherit the retained enrollment.
        close_sql_owner()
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


def _check_quepaxa_recovery_authority(cluster, boot, image):
    # A live, clean boot is never authority to discard this image, even
    # when the service and request grant are authentic.
    binding = image["binding"]
    body = json.dumps(
        {
            "recover_native_entry": {
                "boot": boot,
                "entry": {
                    "table_id": binding["table_id"],
                    "descriptor": binding["descriptor"],
                    "initialized": image,
                },
            }
        }
    ).encode()
    header = "X-Antfly-Raft-Mutation-Outcome"

    def post(url, grant):
        return requests.post(
            url + "/internal/v1/query-population-job",
            data=body,
            headers={
                **internal_service_headers(),
                **grant,
                "Content-Type": "application/octet-stream",
                "X-Antfly-Raft-Mutation-Remaining-Ms": "3000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
            timeout=4,
        )

    for url in cluster.metadata_admin_urls:
        for grant in ({}, setting_authority_header(body + b" ", "admin")):
            response = post(url, grant)
            assert response.status_code == 403
            assert response.headers[header] == "not-proposed-v1"

    def rejected_by_owner():
        for url in cluster.metadata_admin_urls:
            response = post(url, setting_authority_header(body, "admin"))
            if response.status_code == 503:
                continue
            assert response.headers[header] == "not-proposed-v1"
            assert response.status_code == 409, response.text
            assert response.text == "SqlRelationOwnerChanged"
            return True
        return False

    assert wait_until(rejected_by_owner, timeout_s=20), cluster.debug_logs()


def _enroll_with_decoder_check(cluster, *, minimum, initial=None):
    """Check the registration decoder independently of the ordinary table ceiling."""
    if cluster.backend != "quepaxa":
        cluster._enroll_store_roots()
        return

    from test_backup_restore import _is_metadata_not_leader_response

    def status(index, deadline):
        # This POST reads a linearizable snapshot. Root enrollment and decoder
        # assertions stay outside the loop. Never substitute another voter.
        while (remaining := deadline - time.monotonic()) > 0:
            cluster.assert_processes_alive()
            response = cluster.metadata_snapshot_response(
                index, request_timeout_s=min(remaining, 5)
            )
            if response.status_code == 200:
                return response.json()["status"]
            if (
                response.status_code != 503
                or not _is_metadata_not_leader_response(response)
                or response.text.strip() != "metadata authority unavailable"
            ):
                raise AssertionError(
                    f"catalog voter {index + 1} returned HTTP {response.status_code}"
                )
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        raise AssertionError(f"catalog voter {index + 1} did not establish authority")

    baseline = status(0, time.monotonic() + 10)
    if initial is not None:
        assert baseline["store_registration_protocol_version"] == initial
    ceiling = baseline["table_topology_protocol_version"]
    cluster._enroll_store_roots()
    deadline = time.monotonic() + 10
    for index in range(len(cluster.metadata_procs)):
        current = status(index, deadline)
        assert current["store_registration_protocol_version"] >= minimum
        assert current["table_topology_protocol_version"] == ceiling


@pytest.mark.parametrize(
    "problem",
    ["transient", "denied", "unknown", "unmarked", "stale", "topology", "expired"],
)
def test_enrollment_snapshot_retries_only_proven_authority_loss(monkeypatch, problem):
    from types import SimpleNamespace

    calls = []
    now = 0.0

    def sleep(delay):
        nonlocal now
        now += delay

    monkeypatch.setitem(
        globals(), "time", SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    )

    def snapshot(index, *, request_timeout_s):
        assert 0 < request_timeout_s <= 5
        calls.append(index)
        if problem == "expired" and calls == [0, "enroll", 0]:
            sleep(request_timeout_s)
        response = requests.Response()
        if index == 1 and problem == "expired":
            # The two enrolled voters together consume the shared budget.
            sleep(request_timeout_s)
        if calls == [0, "enroll", 0, 1] and problem not in {"stale", "topology"}:
            response.status_code = 403 if problem == "denied" else 503
            if problem != "unmarked":
                response.headers["X-Antfly-Metadata-Not-Leader"] = "true"
            response._content = (
                b"unknown"
                if problem == "unknown"
                else b"metadata authority unavailable"
            )
        else:
            response.status_code = 200
            response._content = json.dumps(
                {
                    "status": {
                        "store_registration_protocol_version": (
                            391
                            if len(calls) == 1 or (problem == "stale" and index == 1)
                            else 401
                        ),
                        "table_topology_protocol_version": (
                            138 if problem == "topology" and index == 1 else 137
                        ),
                    }
                }
            ).encode()
        return response

    cluster = SimpleNamespace(
        backend="quepaxa",
        metadata_procs=[1, 2, 3],
        assert_processes_alive=lambda: None,
        metadata_snapshot_response=snapshot,
        _enroll_store_roots=lambda: calls.append("enroll"),
    )
    if problem == "transient":
        _enroll_with_decoder_check(cluster, minimum=401, initial=391)
        assert calls == [0, "enroll", 0, 1, 1, 2]
    else:
        with pytest.raises(AssertionError):
            _enroll_with_decoder_check(cluster, minimum=401, initial=391)
        assert calls == [0, "enroll", 0, 1]
        if problem == "expired":
            assert now == 10


def _boot_observation(metadata_url, table_id=None, *, node=2, timeout_s=4):
    query = {"node": node}
    if table_id is not None:
        query["binding_table"] = table_id
    return _catalog_read(
        metadata_url,
        {"sql_relation_boot_read": query},
        grant="admin",
        timeout_s=timeout_s,
    )


def _catalog_read(metadata_url, request, *, grant="read", timeout_s=4):
    body = json.dumps(request).encode()
    response = requests.post(
        metadata_url + "/internal/v1/system-catalog",
        data=body,
        headers={
            **internal_service_headers(),
            **setting_authority_header(body, grant),
            "Content-Type": "application/json",
            "X-Antfly-Raft-Mutation-Remaining-Ms": str(
                max(1, min(3000, int(timeout_s * 1000)))
            ),
            "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
            "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
        },
        timeout=timeout_s,
        allow_redirects=False,
    )
    if response.status_code in (409, 503, 504):
        return None
    response.raise_for_status()
    assert response.status_code == 200
    return response.json()


def _block_retirement_rename(root):
    # The owner is stopped. A regular file prevents rename-to-trash even
    # when running as a privileged CI user. Never remove a nonempty queue.
    trash = root / ".antfly-drop-trash"
    if trash.exists():
        trash.rmdir()
    trash.touch(exist_ok=False)
    return trash


def _committed_private_retirement(root, job, *, wait=False):
    # A single-entry batch has a stable address across phase changes.
    plan = job["plan"]
    name = plan["child"]["name"].encode()
    entry = (
        (1).to_bytes(4, "little")
        + plan["child_ranges"][0]["group_id"].to_bytes(8, "little")
        + len(name).to_bytes(4, "little")
        + name
        + bytes([1])
        + plan["child"]["table_id"].to_bytes(8, "little")
        + bytes(plan["id"])
        + bytes(job["plan_digest"])
    )
    magic = b"AFRTBT2\x00"
    digest = hashlib.sha256(magic + entry).hexdigest()
    path = root / ".antfly-replica-retirement" / f"batch-{digest}.bin"
    committed = magic + bytes([2]) + entry
    expected = committed + hashlib.sha256(committed).digest()
    if wait:
        assert wait_until(
            lambda: path.is_file() and path.read_bytes() == expected, timeout_s=20
        )
    assert path.read_bytes() == expected
    return path


def _enroll_raft_boot_owner(server):
    incarnation = registered_local_incarnation(server)
    proof = _proof(server, incarnation, 2, "proof")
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
        observed = _boot_observation(server.metadata_admin_url)
        if not observed or not observed["registration_current"]:
            return None
        record = observed["record"]
        if record["phase"] != "ready":
            return None
        assert bytes(observed["sql_binding_pq_key_id"]).hex() == key_id
        assert bytes(observed["fk_generation_pq_key_id"]).hex() == key_id
        return record

    first = wait_until(ready, timeout_s=30, interval_s=0.2)
    assert first, server.debug_logs()
    return ready, first


def _private_fk_checkpoint(server, child_id, phase, *, replicated_parent=False):
    work = _catalog_read(server.metadata_admin_url, {"fk_initial_create_work": 0})
    assert work and work["phase"] == phase and work["child_table_id"] == child_id
    if phase != "publishing_child":
        assert work["native_owner"]
    job = _catalog_read(
        server.metadata_admin_url, {"fk_initial_create_status": child_id}
    )
    assert job["phase"] == phase and job["revision"] == work["revision"]
    assert len(job["child_provisioned"]) == 1
    # One range on each side. The exact prefix must be committed when we kill
    # the owner, even if its next physical effect has already happened.
    completed = (
        "staging_parents",
        "activating_parents",
        "acknowledging_parents",
        "published_hidden",
        "publishing_child",
    ).index(phase)
    for index, key in enumerate(
        ("parent_staged", "parent_activated", "parent_acknowledged", "child_released")
    ):
        assert len(job[key]) == int(index < completed), (phase, key)
    image = job["native_child_binding" if replicated_parent else "native_initialized"]
    assert image["kind"] == "initialized" and image["version"] == 2
    assert image["binding"]["table_id"] == child_id
    assert image["creation_scope"]["plan_id"] == job["plan"]["id"]
    plan_id = bytes(job["plan"]["id"])
    plan_digest = bytes(job["plan_digest"])
    assert len(plan_id) == 16 and len(plan_digest) == 32
    # Match each authority exactly. The replicated parent's generation
    # publication signs the sealed plan. A tracked native lifetime uses
    # initial_child.scopeFor to distinguish that plan from a restore.
    if replicated_parent:
        assert not job["plan"].get("track_native_lifetime", False)
        expected = plan_digest
    else:
        assert job["plan"]["track_native_lifetime"]
        expected = blake3(
            b"antfly/sql-relation-initial-fk-child/v1\x00" + plan_id + plan_digest
        ).digest()
    assert bytes(image["creation_scope"]["plan_digest"]) == expected
    response = requests.get(
        server.api_url + "/tables/raft_child",
        auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
        timeout=5,
    )
    assert response.status_code == 404, response.status_code
    return job


@pytest.fixture
def standalone_initial_fk_gate(creation, monkeypatch):
    """Hold only the next FK catalog proposal at one exact private checkpoint."""
    if not creation.startswith("inline_hidden"):
        yield None
        return

    import http.client
    import threading
    from contextlib import closing
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import urlsplit

    import conftest

    phase, action = {
        "inline_hidden": ("staging_parents", "parent_staged"),
        "inline_hidden_crash": ("staging_parents", "parent_staged"),
        "inline_hidden_replay_crash": ("staging_parents", "parent_staged"),
        "inline_hidden_staged_crash": ("activating_parents", "parent_activated"),
        "inline_hidden_activated_crash": (
            "acknowledging_parents",
            "parent_acknowledged",
        ),
        "inline_hidden_acknowledged_crash": ("published_hidden", "child_released"),
        "inline_hidden_released_crash": ("publishing_child", "publish_child"),
    }[creation]
    blocked = threading.Event()
    release_gate = threading.Event()
    target = None

    class Gate(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def handle(self):
            self.connection.settimeout(15)
            with closing(
                http.client.HTTPConnection(target.hostname, target.port, timeout=15)
            ) as self.upstream:
                try:
                    super().handle()
                except (OSError, http.client.HTTPException):
                    # A killed data owner may leave a reply in flight. Never retry it.
                    self.close_connection = True

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if (
                self.command == "POST"
                and self.path == "/internal/v1/system-catalog"
                and b'"fk_initial_create_mutate"' in body
                and not release_gate.is_set()
                and json.loads(body).get("fk_initial_create_mutate", {}).get("action")
                == action
            ):
                blocked.set()
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            headers = {
                k: v
                for k, v in self.headers.items()
                if k.lower() not in {"host", "connection"}
            }
            self.upstream.request(self.command, self.path, body=body, headers=headers)
            with self.upstream.getresponse() as response:
                payload = response.read()
                self.send_response(response.status)
                for k, v in response.getheaders():
                    if k.lower() not in {
                        "connection",
                        "content-length",
                        "transfer-encoding",
                    }:
                        self.send_header(k, v)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = forward

    original = conftest._data_command
    with ThreadingHTTPServer(("127.0.0.1", 0), Gate) as proxy:

        def command(*args, **kwargs):
            nonlocal target
            if not release_gate.is_set():
                target = urlsplit(kwargs["metadata_admin_base_uri"])
                assert target.scheme == "http" and target.hostname == "127.0.0.1"
                kwargs["metadata_admin_base_uri"] = (
                    f"http://127.0.0.1:{proxy.server_port}"
                )
            return original(*args, **kwargs)

        monkeypatch.setattr(conftest, "_data_command", command)
        thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            yield phase, blocked, release_gate
        finally:
            proxy.shutdown()
            thread.join()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "creation",
    [
        "empty",
        "populated",
        "inline",
        "inline_hidden",
        "populated_crash",
        "inline_crash",
        "inline_hidden_crash",
        "inline_hidden_staged_crash",
        "inline_hidden_activated_crash",
        "inline_hidden_acknowledged_crash",
        "inline_hidden_released_crash",
        "inline_hidden_replay_crash",
    ],
)
def test_raft_sql_boot_claim_and_clean_adoption_after_pq_enrollment(
    creation, monkeypatch, standalone_initial_fk_gate
):
    # The native lock and preparation receivers require an authority distinct
    # from transport authentication. Keep it stable across this fixture's boots.
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_SECRET", os.urandom(32).hex())
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_ISSUER", "boot-enrollment-test")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StatefulAntflyServer(
        binary, "127.0.0.1", 0, auth_enabled=True, enroll_store_root=False
    )
    try:
        ready, first = _enroll_raft_boot_owner(server)
        created = _sql(
            server, "CREATE UNLOGGED TABLE raft_image (id BIGINT PRIMARY KEY)"
        )
        table_id = int(created["ddl_receipt"]["table_id"])
        assert _sql(server, "INSERT INTO raft_image VALUES (7)")["rows_affected"] == 1
        original = _boot_observation(server.metadata_admin_url, table_id)["initialized"]
        assert original["kind"] == "initialized" and original["version"] == 2
        assert original["boot_generation"] == first["generation"]

        # This independent image will exercise source retirement after adoption.
        retirement = _sql(
            server, "CREATE UNLOGGED TABLE raft_retire (id BIGINT PRIMARY KEY)"
        )
        retire_id = int(retirement["ddl_receipt"]["table_id"])
        assert _sql(server, "INSERT INTO raft_retire VALUES (9)")["rows_affected"] == 1

        # Observe the physical generation separately from the asynchronous
        # catalog migration. An owner receipt alone cannot certify both.
        expected = [["7"]] if creation.startswith("populated") else []
        inline_sql = (
            "CREATE UNLOGGED TABLE raft_child (id BIGINT PRIMARY KEY, "
            "parent_id BIGINT, CONSTRAINT fk_raft_parent FOREIGN KEY (parent_id) "
            "REFERENCES raft_image(id))"
        )
        inline = creation.startswith("inline")
        if inline:
            # Initial creation has a recoverable reservation on both images.
            added = _sql(server, inline_sql)
        else:
            _sql(
                server,
                "CREATE UNLOGGED TABLE raft_child (id BIGINT PRIMARY KEY, parent_id BIGINT)",
            )
            if creation.startswith("populated"):
                inserted = _sql(server, "INSERT INTO raft_child VALUES (7, 7)")
                assert inserted["rows_affected"] == 1
            # ALTER can cancel a lost native publication only within one
            # physical root. Cover that path on empty and populated data.
            added = _sql(
                server,
                "ALTER TABLE raft_child ADD CONSTRAINT fk_raft_parent "
                "FOREIGN KEY (parent_id) REFERENCES raft_child(id)",
            )

        def published():
            response = requests.get(
                server.api_url + "/tables/raft_child",
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=5,
            )
            if response.ok and "fk_raft_parent" in response.text:
                return int(response.json()["table_id"])
            return None

        def fully_enforced():
            return _single_range_enforced(server.api_url, "raft_child")

        hidden = creation.startswith("inline_hidden")
        if hidden:
            stop_phase, blocked, release_gate = standalone_initial_fk_gate
            assert blocked.wait(15), (stop_phase, server.debug_logs())
            child_id = int(added["ddl_receipt"]["table_id"])
            query = {"fk_initial_create_status": child_id}
            prior_job = _private_fk_checkpoint(server, child_id, stop_phase)
            assert prior_job["plan"]["parents"][0]["table"]["table_id"] == table_id
            child_before = prior_job["native_initialized"]
            assert child_before["identity"] == first["identity"]
            assert child_before["binding"]["native_instance"] == first["instance"]
        else:
            child_id = wait_until(published, timeout_s=30)
            assert child_id, (added, server.debug_logs())

            assert wait_until(fully_enforced, timeout_s=30), server.debug_logs()
            assert _sql(server, "SELECT parent_id FROM raft_child")["rows"] == expected

            if creation == "inline_crash":
                assert (
                    _sql(server, "INSERT INTO raft_child VALUES (1, 7)")[
                        "rows_affected"
                    ]
                    == 1
                )
                assert _sql(server, "SELECT parent_id FROM raft_child")["rows"] == [
                    ["7"]
                ]
            child_before = _boot_observation(server.metadata_admin_url, child_id)[
                "initialized"
            ]
        assert child_before["kind"] == "initialized" and child_before["version"] == 2
        assert child_before["boot_generation"] == first["generation"]
        if creation.startswith("inline"):
            assert child_before["creation_scope"]["plan_id"]
            assert child_before["creation_scope"]["plan_digest"]

        crash = creation.endswith("_crash")
        server.data_proc.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        assert server.data_proc.wait(timeout=30) == (-signal.SIGKILL if crash else 0), (
            server.debug_logs()
        )
        closed = _boot_observation(server.metadata_admin_url)["record"]
        assert (
            closed["phase"] == ("ready" if crash else "clean")
            and closed["generation"] == first["generation"]
        )
        if hidden:
            assert _catalog_read(server.metadata_admin_url, query) == prior_job
            group = prior_job["plan"]["child_ranges"][0]["group_id"]
            old_group = server.replica_root / f"group-{group}"
            assert (old_group / "table-db").is_dir(), old_group
            if not crash:
                release_gate.set()
        replay = creation == "inline_hidden_replay_crash"
        if replay:
            trash = _block_retirement_rename(server.replica_root)
        server.pause()
        server.resume()

        # The previous reporter is stale. The new one must answer the remote
        # preflight challenge with a signed claim before any boot can advance.
        second = wait_until(ready, timeout_s=30, interval_s=0.2)
        assert second, server.debug_logs()
        assert second["generation"] == first["generation"] + 1
        assert second["instance"] != first["instance"]
        assert second["unclean_restart"] == crash
        if crash:
            seen = {table_id, child_id, retire_id}
            if hidden:
                # Cancellation must be durable before the owner can serve.
                job = _catalog_read(
                    server.metadata_admin_url, {"fk_initial_create_status": child_id}
                )
                assert job["phase"] == "canceled", job
                assert job.get("native_initialized") is None
                assert job["plan_digest"] == prior_job["plan_digest"]
                assert job["plan"]["id"] == prior_job["plan"]["id"]
                loss = job["lost_native_boot"]
                assert loss["phase"] == stop_phase
                for receipts in (
                    "child_provisioned",
                    "parent_staged",
                    "parent_activated",
                    "parent_acknowledged",
                    "child_released",
                ):
                    assert job[receipts] == prior_job[receipts]
                assert loss["generation"] == second["generation"]
                assert loss["claim_digest"] == second["claim_digest"]
                assert any(loss["child_digest"])
                assert (
                    loss["physical_root_incarnation"]
                    == child_before["binding"]["physical_root_incarnation"]
                )
                response = requests.get(
                    server.api_url + "/tables/raft_child",
                    auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                    timeout=5,
                )
                assert response.status_code == 404, response.text
                # A fresh DDL request must reclaim the name and parent locks.
                release_gate.set()
                _sql(server, inline_sql)
                assert wait_until(published, timeout_s=30), server.debug_logs()
            for name in ("raft_image", "raft_child", "raft_retire"):
                assert _sql(server, f"SELECT id FROM {name}")["rows"] == []
                response = requests.get(
                    server.api_url + f"/tables/{name}",
                    auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                    timeout=5,
                )
                response.raise_for_status()
                replacement = int(response.json()["table_id"])
                assert replacement not in seen
                seen.add(replacement)
                receipt = _boot_observation(server.metadata_admin_url, replacement)[
                    "initialized"
                ]
                assert receipt["version"] == 2 and receipt["kind"] == "initialized"
                assert receipt["boot_generation"] == second["generation"]
                assert receipt["binding"]["descriptor"]["data_generation"] == (
                    1 if hidden and name == "raft_child" else 2
                )
                for previous in (original, child_before):
                    assert (
                        receipt["binding"]["physical_root_incarnation"]
                        != previous["binding"]["physical_root_incarnation"]
                    )
            assert wait_until(fully_enforced, timeout_s=30), server.debug_logs()
            assert (
                _sql(server, "INSERT INTO raft_image VALUES (17)")["rows_affected"] == 1
            )
            if not inline:
                assert (
                    _sql(server, "INSERT INTO raft_child VALUES (17, NULL)")[
                        "rows_affected"
                    ]
                    == 1
                )
            assert (
                _sql(server, "INSERT INTO raft_child VALUES (2, 17)")["rows_affected"]
                == 1
            )
            parent = "raft_image" if inline else "raft_child"
            for stmt in (
                "INSERT INTO raft_child VALUES (3, 7)",
                f"DELETE FROM {parent} WHERE id = 17",
            ):
                rejected = requests.post(
                    server.api_url + "/sql",
                    json={"statement": stmt},
                    auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                    timeout=30,
                )
                assert not rejected.ok and rejected.json()["code"] == "23503", (
                    stmt,
                    rejected.text,
                    server.debug_logs(),
                )
            assert _sql(server, "SELECT id FROM raft_image")["rows"] == [["17"]]
            child_rows = _sql(
                server, "SELECT id, parent_id FROM raft_child ORDER BY id"
            )["rows"]
            assert child_rows == (
                [["2", "17"]] if inline else [["2", "17"], ["17", None]]
            )
            if replay:
                pending = _committed_private_retirement(server.replica_root, prior_job)
                assert (old_group / "table-db").is_dir()
                server.data_proc.kill()
                assert server.data_proc.wait(timeout=30) == -signal.SIGKILL
                server.pause()
                trash.unlink()
                server.resume()
                third = wait_until(ready, timeout_s=45, interval_s=0.2)
                assert third and third["unclean_restart"], server.debug_logs()
                assert third["generation"] == second["generation"] + 1
                assert wait_until(lambda: not pending.exists(), timeout_s=25), (
                    server.debug_logs()
                )
                assert _sql(server, "SELECT id FROM raft_child")["rows"] == []
                assert wait_until(fully_enforced, timeout_s=30), server.debug_logs()
            if hidden:
                assert wait_until(lambda: not old_group.exists(), timeout_s=25), (
                    old_group,
                    server.debug_logs(),
                )
            return
        assert _sql(server, "SELECT id FROM raft_image")["rows"] == [["7"]]
        adopted = _boot_observation(server.metadata_admin_url, table_id)["initialized"]
        assert adopted["kind"] == "adopted" and adopted["version"] == 2
        assert adopted["boot_generation"] == second["generation"]
        if hidden:
            assert wait_until(published, timeout_s=30) == child_id, server.debug_logs()
        child_after = _boot_observation(server.metadata_admin_url, child_id)[
            "initialized"
        ]
        assert child_after["kind"] == "adopted" and child_after["version"] == 2
        assert child_after["boot_generation"] == second["generation"]
        assert child_after["binding"]["native_instance"] == second["instance"]
        assert (
            child_after["binding"]["physical_root_incarnation"]
            == child_before["binding"]["physical_root_incarnation"]
        )
        assert child_after.get("creation_scope") == child_before.get("creation_scope")
        assert _sql(server, "SELECT parent_id FROM raft_child")["rows"] == expected
        assert wait_until(fully_enforced, timeout_s=30), server.debug_logs()
        assert _sql(server, "SELECT id FROM raft_retire")["rows"] == [["9"]]

        def retired(name):
            response = requests.post(
                server.api_url + "/sql",
                json={"statement": f"SELECT id FROM {name}"},
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=5,
            )
            return (
                response.status_code == 400 and response.json().get("code") == "42P01"
            )

        # Exercise the durable retirement ledger for adopted images. A
        # standalone FK generation plan cannot settle a lost native DROP.
        for name in ("raft_child", "raft_retire"):
            dropped = _sql(server, f"DROP TABLE {name} CASCADE")
            assert wait_until(lambda name=name: retired(name), timeout_s=35), (
                dropped,
                server.debug_logs(),
            )
        # Removing the child must leave the separately adopted parent live.
        assert _sql(server, "SELECT id FROM raft_image")["rows"] == [["7"]]
        assert (
            adopted["binding"]["physical_root_incarnation"]
            == original["binding"]["physical_root_incarnation"]
        )
    finally:
        server.stop()


def _publish_adopted_fk(server, previous, boot, publish):
    # Do not let a previously released child publish against the old reporter
    # before the replacement boot has signed its own adoption.
    query = {"fk_initial_create_status": previous["plan"]["child"]["table_id"]}

    def adopted():
        job = _catalog_read(server.metadata_admin_url, query)
        if job:
            assert job["phase"] not in {"published", "canceled", "canceling"}
            if job.get("native_child_adoption"):
                return job
        return None

    pending = wait_until(adopted, timeout_s=30)
    assert pending, server.debug_logs()
    before = previous["native_child_binding"]
    image = pending["native_child_adoption"]
    assert image["version"] == 2 and image["kind"] == "adopted"
    assert image["boot_generation"] == boot["generation"]
    assert image["reporter_incarnation"] == boot["reporter_incarnation"]
    assert image["identity"] == before["identity"] == boot["identity"]
    assert image["creation_scope"] == before["creation_scope"]
    assert image["binding"] == dict(before["binding"], native_instance=boot["instance"])
    publish.set()

    def published():
        job = _catalog_read(server.metadata_admin_url, query)
        return job if job and job["phase"] == "published" else None

    job = wait_until(published, timeout_s=30)
    assert job, server.debug_logs()
    assert job["revision"] > pending["revision"] > previous["revision"]
    assert job["plan_digest"] == previous["plan_digest"]
    assert job["native_child_binding"] == before
    assert job["native_child_adoption"] == image
    assert job["native_child_resumed"]
    assert not job.get("native_child_replaced") and not job.get(
        "native_child_store_replaced"
    )
    assert not job.get("lost_native_boot")
    assert not job["child_canceled"] and not job["parent_canceled"]
    assert job["child_provisioned"] == previous["child_provisioned"]
    for key in ("parent_staged", "parent_activated", "parent_acknowledged"):
        assert len(job[key]) == 1
        if previous[key]:
            assert job[key] == previous[key]
    assert len(job["child_released"]) == 1
    assert job["child_released"] != previous["child_released"]
    assert (
        _boot_observation(server.metadata_admin_url, image["binding"]["table_id"])[
            "initialized"
        ]
        == image
    )
    group = job["plan"]["child_ranges"][0]["group_id"]
    marker = server.replica_root / "native-initial-fk" / f"{group:016x}.json"
    assert wait_until(
        lambda: not marker.exists() and not marker.with_suffix(".binding").exists(),
        timeout_s=25,
    ), server.debug_logs()
    assert (server.replica_root / f"group-{group}" / "table-db").is_dir()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("creation", ["inline_hidden_released_crash"])
def test_raft_sql_boot_resumes_private_fk_with_replicated_parent(
    monkeypatch, standalone_initial_fk_gate
):
    """Replicated parent effects survive. Resume the original child and plan."""
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_SECRET", os.urandom(32).hex())
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_ISSUER", "boot-enrollment-test")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StatefulAntflyServer(binary, "127.0.0.1", 0, auth_enabled=True)
    try:
        ready, first = _enroll_raft_boot_owner(server)
        parent = _sql(server, "CREATE TABLE raft_parent (id BIGINT PRIMARY KEY)")
        parent_id = int(parent["ddl_receipt"]["table_id"])
        assert _sql(server, "SELECT id FROM raft_parent")["rows"] == []
        assert _sql(server, "INSERT INTO raft_parent VALUES (7)")["rows_affected"] == 1
        created = _sql(
            server,
            "CREATE UNLOGGED TABLE raft_child (id BIGINT PRIMARY KEY, "
            "parent_id BIGINT, CONSTRAINT fk_raft_parent FOREIGN KEY (parent_id) "
            "REFERENCES raft_parent(id))",
        )
        child_id = int(created["ddl_receipt"]["table_id"])
        phase, blocked, publish = standalone_initial_fk_gate
        assert blocked.wait(15), (phase, server.debug_logs())
        job = _private_fk_checkpoint(server, child_id, phase, replicated_parent=True)
        assert job["plan"]["parents"][0]["table"]["table_id"] == parent_id
        original = job["native_child_binding"]
        assert original["boot_generation"] == first["generation"]
        assert original["binding"]["native_instance"] == first["instance"]
        server.data_proc.kill()
        assert server.data_proc.wait(timeout=30) == -signal.SIGKILL
        assert (
            _catalog_read(
                server.metadata_admin_url, {"fk_initial_create_status": child_id}
            )
            == job
        )
        server.pause()
        server.resume()
        second = wait_until(ready, timeout_s=30, interval_s=0.2)
        assert second and second["unclean_restart"], server.debug_logs()
        assert second["generation"] == first["generation"] + 1
        assert second["instance"] != first["instance"]
        _publish_adopted_fk(server, job, second, publish)
        assert wait_until(
            lambda: _single_range_enforced(server.api_url, "raft_child"), timeout_s=30
        ), server.debug_logs()
        assert _sql(server, "SELECT id FROM raft_parent")["rows"] == [["7"]]
        assert _sql(server, "SELECT id FROM raft_child")["rows"] == []
        assert (
            _sql(server, "INSERT INTO raft_child VALUES (1, 7)")["rows_affected"] == 1
        )
        for stmt in (
            "INSERT INTO raft_child VALUES (2, 8)",
            "DELETE FROM raft_parent WHERE id = 7",
        ):
            response = requests.post(
                server.api_url + "/sql",
                json={"statement": stmt},
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=30,
            )
            assert not response.ok and response.json()["code"] == "23503", stmt
        assert _sql(server, "SELECT parent_id FROM raft_child")["rows"] == [["7"]]
        assert _sql(server, "SELECT id FROM raft_parent")["rows"] == [["7"]]
    finally:
        server.stop()


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        # This test observes the transition from registration to enrollment.
        # The shared cluster otherwise enrolls every store before yielding.
        pytest.param(
            {"backend": "raft", "auth_enabled": True, "snapshot_enrollment_nodes": ()},
            id="raft",
        ),
        _quepaxa_backend(auth_enabled=True, snapshot_enrollment_nodes=()),
        _protected_voter(
            "raft",
            test_id="protected-raft",
            auth_enabled=True,
            owner_volume=True,
            snapshot_enrollment_nodes=(),
        ),
        _protected_voter(
            "quepaxa",
            test_id="protected-quepaxa",
            auth_enabled=True,
            owner_volume=True,
            snapshot_enrollment_nodes=(),
        ),
    ],
    indirect=True,
)
def test_sql_boot_pin_survives_metadata_failover_and_owner_restart(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    node = cluster.data_node_ids[0]
    writer = cluster.data_api_urls[0]
    protected = (
        f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING" in cluster.process_env
    )
    _enroll_with_decoder_check(cluster, minimum=401, initial=391)
    if cluster.backend == "quepaxa":
        # Root enrollment activates the proof decoder after the initial
        # registration. Re-register immediately instead of waiting for a probe.
        owner = cluster.data_procs[0]
        owner.send_signal(signal.SIGTERM)
        assert owner.wait(timeout=30) == 0, cluster.debug_logs()
        cluster.restart_crashed_node(metadata=False, index=0)
    leader = (
        1
        if cluster.backend == "quepaxa"
        else cluster.metadata_stable_leader_id(timeout_s=30)
    )
    assert leader, cluster.debug_logs()

    def observe(voter, *, table_id=None, phase="ready", after=0):
        def current():
            reply = _boot_observation(
                cluster.metadata_admin_urls[voter - 1], table_id, node=node
            )
            if not reply or not reply["registration_current"]:
                return None
            if (
                table_id is None
                and phase == "ready"
                and not reply.get("sql_binding_pq_key_id")
            ):
                return None
            if reply["record"]["generation"] <= after:
                return None
            return reply if reply["record"]["phase"] == phase else None

        value = wait_until(current, timeout_s=120 if after else 30, interval_s=0.25)
        assert value, cluster.debug_logs()
        return value

    before = observe(leader)
    pin = bytes(before["sql_binding_pq_key_id"])
    assert len(pin) == 32 and any(pin)
    if protected:
        # Both images require the enrolled verifier. Repeating enrollment
        # between writes must preserve the pin and the first receipt.
        created = _sql(
            cluster,
            "CREATE UNLOGGED TABLE prior_image (id BIGINT PRIMARY KEY)",
            api_url=writer,
        )
        prior_table = int(created["ddl_receipt"]["table_id"])
        assert (
            _sql(cluster, "INSERT INTO prior_image VALUES (7)", api_url=writer)[
                "rows_affected"
            ]
            == 1
        )
        prior = observe(leader, table_id=prior_table)["initialized"]
        assert prior["kind"] == "initialized" and prior["version"] == 2
        cluster._enroll_store_roots()
        assert bytes(observe(leader)["sql_binding_pq_key_id"]) == pin
        assert observe(leader, table_id=prior_table)["initialized"] == prior
    created = _sql(
        cluster,
        "CREATE UNLOGGED TABLE failover_image (id BIGINT PRIMARY KEY)",
        api_url=writer,
    )
    table = int(created["ddl_receipt"]["table_id"])
    inserted = _sql(cluster, "INSERT INTO failover_image VALUES (8)", api_url=writer)
    assert inserted["rows_affected"] == 1
    original = observe(leader, table_id=table)["initialized"]
    assert original["kind"] == "initialized" and original["version"] == 2
    assert original["boot_generation"] == before["record"]["generation"]

    if protected and cluster.backend == "quepaxa":
        _check_quepaxa_recovery_authority(cluster, before["record"], original)

    # Keep the original metadata voter offline for the drain and new claim.
    old = cluster.metadata_procs[leader - 1]
    old.kill()
    old.wait(timeout=10)
    successor = (
        2
        if cluster.backend == "quepaxa"
        else cluster.metadata_stable_leader_id(timeout_s=30)
    )
    assert successor and successor != leader, cluster.debug_logs()
    assert bytes(observe(successor)["sql_binding_pq_key_id"]) == pin
    assert observe(successor, table_id=table)["initialized"] == original

    owner = cluster.data_procs[0]
    owner.send_signal(signal.SIGTERM)
    assert owner.wait(timeout=30) == 0, cluster.debug_logs()
    closed = observe(successor, phase="clean")
    assert closed["record"]["generation"] == original["boot_generation"]
    if protected:
        replicas = cluster.data_volumes[0] / f"data-{node}-replicas"
        stores = list(replicas.glob("group-*/table-db"))
        assert len(stores) == 2
        for store in stores:
            assert any((store / "runs").glob("*.tbl"))
            for root in (store, store / "change_journal"):
                assert (root / "directory.key").stat().st_size > 0
                assert (root / "wal.protection").stat().st_size == 64
                assert not (root / "wal.log").exists()
                assert not any((root / "wal").glob("*"))
    cluster.restart_crashed_node(metadata=False, index=0)
    reopened = observe(successor)
    assert bytes(reopened["sql_binding_pq_key_id"]) == pin
    current = reopened["record"]
    assert current["generation"] == original["boot_generation"] + 1
    assert current["instance"] != before["record"]["instance"]
    assert not current["unclean_restart"]
    adopted = observe(successor, table_id=table)["initialized"]
    assert adopted["kind"] == "adopted" and adopted["version"] == 2
    assert adopted["boot_generation"] == current["generation"]
    assert (
        adopted["binding"]["physical_root_incarnation"]
        == original["binding"]["physical_root_incarnation"]
    )
    assert _sql(cluster, "SELECT id FROM failover_image", api_url=writer)["rows"] == [
        ["8"]
    ]

    if not protected:
        return
    assert _sql(cluster, "SELECT id FROM prior_image", api_url=writer)["rows"] == [
        ["7"]
    ]
    upgraded = observe(successor, table_id=prior_table)["initialized"]
    assert upgraded["version"] == 2 and upgraded["kind"] == "adopted"
    assert upgraded["boot_generation"] == current["generation"]
    assert (
        upgraded["binding"]["physical_root_incarnation"]
        == prior["binding"]["physical_root_incarnation"]
    )

    # Recover with the metadata voter which missed the clean adoption and
    # only one of the two voters that accepted it. No warm catalog survives.
    cluster.restart_cold_majority(metadata=True, voters=(leader - 1, successor - 1))
    recovered = (
        leader
        if cluster.backend == "quepaxa"
        else cluster.metadata_stable_leader_id(timeout_s=30)
    )
    assert recovered, cluster.debug_logs()
    assert bytes(observe(recovered)["sql_binding_pq_key_id"]) == pin
    assert observe(recovered, table_id=prior_table)["initialized"] == upgraded
    assert observe(recovered, table_id=table)["initialized"] == adopted
    for name, value in (("prior_image", "7"), ("failover_image", "8")):
        assert _sql(cluster, f"SELECT id FROM {name}", api_url=writer)["rows"] == [
            [value]
        ]

    remaining = next(i for i in range(3) if i + 1 not in (leader, successor))
    cluster.restart_crashed_node(metadata=True, index=remaining)
    # A crash must reset both UNLOGGED images and preserve the owner pin.
    owner = cluster.data_procs[0]
    owner.kill()
    owner.wait(timeout=10)
    cluster.restart_crashed_node(metadata=False, index=0)
    reset = observe(recovered, after=current["generation"])
    assert bytes(reset["sql_binding_pq_key_id"]) == pin
    assert reset["record"]["generation"] == current["generation"] + 1
    assert reset["record"]["instance"] != current["instance"]
    assert reset["record"]["unclean_restart"]
    for name, value in (("prior_image", 17), ("failover_image", 18)):
        assert _sql(cluster, f"SELECT id FROM {name}", api_url=writer)["rows"] == []
        result = _sql(cluster, f"INSERT INTO {name} VALUES ({value})", api_url=writer)
        assert result["rows_affected"] == 1

    snapshot = cluster.metadata_snapshot(recovered - 1, request_timeout_s=5)
    replacements = {int(item["table_id"]) for item in snapshot["tables"]}
    assert len(replacements) == 2 and replacements.isdisjoint({prior_table, table})
    for replacement in replacements:
        receipt = observe(recovered, table_id=replacement)["initialized"]
        assert receipt["version"] == 2 and receipt["kind"] == "initialized"
        assert receipt["boot_generation"] == reset["record"]["generation"]
        assert receipt["binding"]["descriptor"]["data_generation"] == 2
        for previous in (adopted, upgraded):
            assert (
                receipt["binding"]["physical_root_incarnation"]
                != previous["binding"]["physical_root_incarnation"]
            )

    owner = cluster.data_procs[0]
    owner.send_signal(signal.SIGTERM)
    assert owner.wait(timeout=30) == 0, cluster.debug_logs()
    observe(recovered, phase="clean")
    cluster.restart_crashed_node(metadata=False, index=0)
    final = observe(recovered, after=reset["record"]["generation"])
    assert bytes(final["sql_binding_pq_key_id"]) == pin
    assert not final["record"]["unclean_restart"]
    for name, value in (("prior_image", "17"), ("failover_image", "18")):
        assert _sql(cluster, f"SELECT id FROM {name}", api_url=writer)["rows"] == [
            [value]
        ]


_encrypted_fk_clusters = pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _protected_voter("quepaxa", auth_enabled=True, owner_volume=True),
        _protected_voter("raft", auth_enabled=True, owner_volume=True),
    ],
    indirect=True,
)


@pytest.fixture
def _preparation_authority(monkeypatch):
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_SECRET", os.urandom(32).hex())
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_ISSUER", "mixed-owner-test")


def _reject_fk_mutations(cluster, writer, parent_api, insert, delete):
    for endpoint, statement in ((writer, insert), (parent_api, delete)):
        rejected = requests.post(
            endpoint + "/sql",
            json={"statement": statement},
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=30,
        )
        assert not rejected.ok and rejected.json()["code"] == "23503", (
            statement,
            rejected.text,
            cluster.debug_logs(),
        )


def _public_fk_table_id(
    writer, name, *, timeout_s=5, replacement=None, observations=None
):
    # Count only observation categories. Do not retain response bodies,
    # session tokens, signed receipts or transport exception messages.
    if observations is None:
        observations = Counter()
    try:
        response = requests.get(
            writer + "/tables/" + name,
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=timeout_s,
            allow_redirects=False,
        )
    except requests.RequestException as error:
        observations[type(error).__name__] += 1
        raise
    if response.status_code != 200:
        observations[f"http_{response.status_code}"] += 1
    response.raise_for_status()
    assert response.status_code == 200
    table_id = int(response.json()["table_id"])
    assert table_id > 0
    if replacement is not None:
        original, constraint = replacement
        if table_id == original:
            observations["retired_table"] += 1
            return None
        if constraint not in response.text:
            observations["missing_constraint"] += 1
            return None
    observations["published"] += 1
    return table_id


def _wait_for_fk_read(read, *, timeout_s, request_limit, retry_not_found=False):
    # Only for positive observations. A missed read cannot establish
    # that a voter is fenced or that a write had no effect.
    deadline = time.monotonic() + timeout_s

    def observe():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        try:
            result = read(min(request_limit, remaining))
        except requests.ReadTimeout:
            return None
        except requests.ConnectionError as err:
            if not local_address_unavailable(err):
                raise
            return None
        return result if time.monotonic() < deadline else None

    return wait_until(observe, timeout_s=timeout_s, retry_not_found=retry_not_found)


def _wait_for_public_fk_table_id(
    writer, name, *, timeout_s=45, replacement=None, observations=None
):
    # CREATE already returned. Only repeat the read proving publication.
    # The recovery check without a new CREATE uses a single direct read.
    return _wait_for_fk_read(
        lambda budget: _public_fk_table_id(
            writer,
            name,
            timeout_s=budget,
            replacement=replacement,
            observations=observations,
        ),
        timeout_s=timeout_s,
        request_limit=5,
        retry_not_found=True,
    )


@pytest.mark.parametrize(
    "case",
    [
        "published",
        "expired",
        "late",
        "denied",
        "unmarked",
        "connection",
        "replacement",
        "no-address",
        "refused",
        "stale",
    ],
)
def test_fk_publication_poll_respects_read_deadline(monkeypatch, case):
    from types import SimpleNamespace

    import helpers

    now = 0
    calls = []
    writer = "http://unused.invalid"

    def sleep(delay):
        nonlocal now
        now += delay

    clock = SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    monkeypatch.setitem(globals(), "time", clock)
    monkeypatch.setattr(helpers, "time", clock)

    def read(url, *, auth, timeout, allow_redirects):
        assert url == writer + "/tables/remote_child"
        assert auth == ("admin", AUTH_BOOTSTRAP_PASSWORD)
        assert not allow_redirects
        calls.append(timeout)
        if len(calls) == 1 or case == "expired":
            sleep(timeout)
            raise requests.ReadTimeout()
        if case == "connection":
            raise requests.ConnectionError()
        if case in ("no-address", "refused") and len(calls) == 2:
            code = errno.EADDRNOTAVAIL if case == "no-address" else errno.ECONNREFUSED
            try:
                raise OSError(code, "socket")
            except OSError as error:
                raise requests.ConnectionError() from error
        if case == "late":
            sleep(timeout)
        response = requests.Response()
        response.status_code = {"denied": 403, "unmarked": 503}.get(case, 200)
        response._content = b'{"table_id": 19}'
        if case == "stale":
            if len(calls) == 2:
                response._content = b'{"table_id": 18, "constraint": "lost_fk"}'
            if len(calls) == 4:
                response._content = b'{"table_id": 19, "constraint": "lost_fk"}'
        if case == "published" and len(calls) == 2:
            response.status_code = 404
        if case == "published" and len(calls) == 3:
            response.status_code = 503
            response._content = b'{"retryable": true}'
        return response

    monkeypatch.setattr(requests, "get", read)
    if case == "replacement":
        with pytest.raises(requests.ReadTimeout):
            _public_fk_table_id(writer, "remote_child")
        assert calls == [5]
        return
    if case in {"denied", "unmarked", "connection", "refused"}:
        error = (
            requests.ConnectionError
            if case in ("connection", "refused")
            else requests.HTTPError
        )
        with pytest.raises(error):
            _wait_for_public_fk_table_id(writer, "remote_child", timeout_s=9)
        assert calls == [5, 3]
        return
    observations = Counter()
    result = _wait_for_public_fk_table_id(
        writer,
        "remote_child",
        timeout_s=9,
        replacement=(18, "lost_fk") if case == "stale" else None,
        observations=observations,
    )
    assert sum(observations.values()) == len(calls)
    assert observations["ReadTimeout"] == (2 if case == "expired" else 1)
    if case == "stale":
        assert observations["retired_table"] == observations["missing_constraint"] == 1
    if case == "published":
        assert observations["http_404"] == observations["http_503"] == 1
    if case == "late":
        assert observations["published"] == 1 and result is None
    if case == "no-address":
        assert result == 19 and calls == [5, 3, 2]
    elif case in ("published", "stale"):
        assert result == 19 and calls == [5, 3, 2, 1]
    else:
        assert result is None and calls == [5, 3] and now == 9


@_encrypted_fk_clusters
@pytest.mark.usefixtures("_preparation_authority")
def test_encrypted_fk_distinct_owners(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    voter = (
        1
        if cluster.backend == "quepaxa"
        else cluster.metadata_stable_leader_id(timeout_s=30)
    )
    assert voter, cluster.debug_logs()
    metadata = cluster.metadata_admin_urls[voter - 1]

    def boot(index, phase="ready", after=0):
        def observe():
            reply = _boot_observation(metadata, node=cluster.data_node_ids[index])
            if (
                reply
                and reply["registration_current"]
                and reply.get("sql_binding_pq_key_id")
            ):
                record = reply["record"]
                if record and record["generation"] > after and record["phase"] == phase:
                    return record
            return None

        result = wait_until(observe, timeout_s=70, interval_s=0.2)
        assert result, cluster.debug_logs()
        return result

    def stop(index, clean):
        proc = cluster.data_procs[index]
        proc.send_signal(signal.SIGTERM if clean else signal.SIGKILL)
        assert proc.wait(timeout=30) == (0 if clean else -signal.SIGKILL), (
            cluster.debug_logs()
        )

    # Force the parent onto the second eligible owner, then bring back the
    # lowest numbered owner for the child. Check the signed placement below.
    stop(0, True)
    if cluster.backend == "quepaxa":
        stop(1, True)
        cluster.restart_crashed_node(metadata=False, index=1)
    parent_boot = boot(1)
    parent_api = cluster.data_api_urls[1]
    parent = _sql(
        cluster,
        "CREATE UNLOGGED TABLE remote_parent (id BIGINT PRIMARY KEY)",
        api_url=parent_api,
    )
    parent_id = int(parent["ddl_receipt"]["table_id"])
    _sql(cluster, "INSERT INTO remote_parent VALUES (42)", api_url=parent_api)
    cluster.restart_crashed_node(metadata=False, index=0)
    child_boot = boot(0)
    writer = cluster.data_api_urls[0]

    def sql(statement):
        return _sql(cluster, statement, api_url=writer)

    sql(
        "CREATE UNLOGGED TABLE remote_child (id BIGINT PRIMARY KEY, parent_id BIGINT, "
        "CONSTRAINT remote_fk FOREIGN KEY (parent_id) REFERENCES remote_parent(id))"
    )

    child_id = _wait_for_public_fk_table_id(writer, "remote_child")
    assert child_id, cluster.debug_logs()

    def image(index, table):
        node = cluster.data_node_ids[index]
        receipt = _boot_observation(metadata, table, node=node)["initialized"]
        assert receipt["version"] == 2 and receipt["identity"]["node_id"] == node
        return receipt

    assert wait_until(
        lambda: _single_range_enforced(writer, "remote_child"), timeout_s=30
    ), cluster.debug_logs()
    original_parent = image(1, parent_id)
    original_child = image(0, child_id)
    assert sql("INSERT INTO remote_child VALUES (1, 42)")["rows_affected"] == 1
    stop(0, False)
    cluster.restart_crashed_node(metadata=False, index=0)
    restarted = boot(0, after=child_boot["generation"])
    assert restarted["unclean_restart"]
    assert boot(1) == parent_boot
    assert image(1, parent_id) == original_parent
    replacement = _public_fk_table_id(writer, "remote_child")
    assert replacement and replacement != child_id
    assert wait_until(
        lambda: _single_range_enforced(writer, "remote_child"), timeout_s=30
    ), cluster.debug_logs()
    new_child = image(0, replacement)
    assert (
        new_child["binding"]["physical_root_incarnation"]
        != original_child["binding"]["physical_root_incarnation"]
    )
    assert sql("SELECT id FROM remote_child")["rows"] == []
    assert sql("SELECT id FROM remote_parent")["rows"] == [["42"]]

    def parent_sql(statement):
        return _sql(cluster, statement, api_url=parent_api)

    assert parent_sql("SELECT id FROM remote_child")["rows"] == []
    # Only the old child's reference has been retired. The surviving
    # parent must be writable and must enforce the next generation.
    assert parent_sql("DELETE FROM remote_parent WHERE id = 42")["rows_affected"] == 1
    assert parent_sql("INSERT INTO remote_parent VALUES (43)")["rows_affected"] == 1
    assert sql("INSERT INTO remote_child VALUES (2, 43)")["rows_affected"] == 1
    _reject_fk_mutations(
        cluster,
        writer,
        parent_api,
        "INSERT INTO remote_child VALUES (3, 42)",
        "DELETE FROM remote_parent WHERE id = 43",
    )
    assert sql("SELECT id FROM remote_parent")["rows"] == [["43"]]
    assert sql("SELECT parent_id FROM remote_child")["rows"] == [["43"]]


def _replacement_boot(metadata, node, old_boot, *, require_fk=False):
    current = _boot_observation(metadata, node=node)
    return _validate_replacement(current, node, old_boot, require_fk=require_fk)


def _validate_replacement(current, node, old_boot, *, require_fk=False):
    if not current or not current["registration_current"]:
        return None
    previous = old_boot["record"]
    boot = current.get("record")
    if not boot or boot["generation"] <= previous["generation"]:
        return None
    assert boot["node_id"] == previous["node_id"] == node
    assert boot["identity"] == previous["identity"]
    assert boot["unclean_restart"] and boot["instance"] != previous["instance"]
    assert boot["phase"] in {"recovering", "ready"}
    assert current["sql_binding_pq_key_id"] == old_boot["sql_binding_pq_key_id"]
    if require_fk:
        pin = current.get("fk_generation_pq_key_id")
        if not pin:
            return None
        assert pin == old_boot["fk_generation_pq_key_id"]
    return boot


def _wait_for_ready_fk_owner(metadata, node, previous, *, timeout_s=120):
    def read(budget):
        current = _boot_observation(metadata, node=node, timeout_s=budget)
        boot = _validate_replacement(current, node, previous)
        return current if boot and boot["phase"] == "ready" else None

    return _wait_for_fk_read(read, timeout_s=timeout_s, request_limit=4)


def _require_recovering_fk_owner(metadata, node, previous):
    # Use a direct observation while the parent is stopped. A missed
    # catalog read or an old registration cannot establish the fence.
    boot = _replacement_boot(metadata, node, previous)
    assert boot and boot["phase"] == "recovering"


def _restart_private_fk_owner(cluster, index, metadata, previous, gate):
    cluster.restart_crashed_node(metadata=False, index=index)
    if gate is None:
        return None
    # SIGKILL cannot fence the old boot in the catalog. A surviving worker
    # can still submit publish_child with the already released image until
    # the catalog admits the next boot. Recovery may need the gate open
    # before it can move from recovering to ready.
    node = cluster.data_node_ids[index]
    after = wait_until(
        lambda: _replacement_boot(metadata, node, previous), timeout_s=60
    )
    assert after, cluster.debug_logs()
    gate.heal()
    return after


@pytest.mark.parametrize(
    "case",
    ["recovered", "late", "denied", "wrong-key", "stale", "recovering", "unavailable"],
)
def test_fk_owner_poll_requires_exact_live_boot_within_deadline(monkeypatch, case):
    from types import SimpleNamespace

    import helpers

    node = 5
    previous = dict(
        registration_current=True,
        sql_binding_pq_key_id=[9] * 32,
        record=dict(
            node_id=node,
            identity={"node_id": node},
            phase="ready",
            generation=3,
            instance=[1],
        ),
    )
    replacement = dict(
        previous["record"], generation=4, instance=[2], unclean_restart=True
    )
    current = dict(previous, record=replacement)
    now = 0
    calls = []

    def sleep(delay):
        nonlocal now
        now += delay

    clock = SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    monkeypatch.setitem(globals(), "time", clock)
    monkeypatch.setattr(helpers, "time", clock)
    monkeypatch.setitem(globals(), "internal_service_headers", dict)
    monkeypatch.setitem(globals(), "setting_authority_header", lambda *_: {})

    def post(url, *, data, headers, timeout, allow_redirects):
        assert url == "http://catalog.invalid/internal/v1/system-catalog"
        assert json.loads(data) == {"sql_relation_boot_read": {"node": node}}
        assert not allow_redirects
        assert int(headers["X-Antfly-Raft-Mutation-Remaining-Ms"]) == min(
            3000, timeout * 1000
        )
        calls.append(timeout)
        if len(calls) == 1 and case not in ("recovering", "unavailable"):
            try:
                raise OSError(errno.EADDRNOTAVAIL, "local port unavailable")
            except OSError as err:
                raise requests.ConnectionError() from err
        response = requests.Response()
        response.status_code = {"denied": 403, "unavailable": 503}.get(case, 200)
        if case == "late":
            sleep(timeout)
        if case == "wrong-key":
            current["sql_binding_pq_key_id"] = [8] * 32
        if case == "recovering":
            replacement["phase"] = "recovering"
        response._content = json.dumps(
            previous if case == "stale" else current
        ).encode()
        return response

    monkeypatch.setattr(requests, "post", post)
    metadata = "http://catalog.invalid"
    if case in ("recovering", "unavailable"):
        if case == "recovering":
            _require_recovering_fk_owner(metadata, node, previous)
        else:
            with pytest.raises(AssertionError):
                _require_recovering_fk_owner(metadata, node, previous)
        assert calls == [4]
    elif case in ("wrong-key", "denied"):
        with pytest.raises(
            AssertionError if case == "wrong-key" else requests.HTTPError
        ):
            _wait_for_ready_fk_owner(metadata, node, previous, timeout_s=3)
        assert calls == [3, 2]
    else:
        observed = _wait_for_ready_fk_owner(metadata, node, previous, timeout_s=3)
        if case == "recovered":
            assert observed == current and calls == [3, 2]
        else:
            assert observed is None and now == 3


@pytest.mark.parametrize("index", [0, 1])
def test_private_fk_publication_waits_for_replacement_boot(monkeypatch, index):
    from types import SimpleNamespace

    nodes = [101, 102]
    node = nodes[index]
    old = dict(node_id=node, generation=2, identity={"node_id": node}, instance=[1])
    previous = dict(
        record=old, sql_binding_pq_key_id="owner", registration_current=True
    )
    replacement = dict(
        old, generation=3, instance=[2], unclean_restart=True, phase="recovering"
    )
    current = dict(previous, record=replacement)
    states = iter([None, previous, dict(current, registration_current=False), current])
    steps = []

    def observe(url, *, node):
        assert url == "metadata" and node == nodes[index]
        steps.append("read")
        return next(states)

    def wait(check, *, timeout_s):
        assert timeout_s > 0
        for _ in range(3):
            assert check() is None
        return check()

    monkeypatch.setitem(globals(), "_boot_observation", observe)
    monkeypatch.setitem(globals(), "wait_until", wait)
    cluster = SimpleNamespace(
        data_node_ids=nodes,
        restart_crashed_node=lambda metadata, index: steps.append((metadata, index)),
    )
    gate = SimpleNamespace(heal=lambda: steps.append("heal"))
    assert (
        _restart_private_fk_owner(cluster, index, "metadata", previous, gate)
        == replacement
    )
    assert steps == [(False, index), "read", "read", "read", "read", "heal"]

    for bad in (
        dict(current, sql_binding_pq_key_id="changed"),
        dict(current, record=dict(replacement, instance=old["instance"])),
        dict(current, record=dict(replacement, unclean_restart=False)),
        dict(current, record=dict(replacement, identity={"node_id": 99})),
    ):
        monkeypatch.setitem(globals(), "_boot_observation", lambda *a, **k: bad)
        with pytest.raises(AssertionError):
            _replacement_boot("metadata", node, previous)


_PARENT_STOPS = {
    "replicated-stage": ("initial_fk_parent_receipt", "staging_parents"),
    "replicated-activated": ("initial_fk_activated", "acknowledging_parents"),
    "replicated-released": ("initial_fk_released", "publishing_child"),
    "parent-only-stage": ("initial_fk_parent_receipt", "staging_parents"),
    "parent-only-activated": ("initial_fk_activated", "acknowledging_parents"),
    "parent-only-released": ("initial_fk_released", "publishing_child"),
}


@pytest.fixture
def private_child_gate(request, monkeypatch):
    """Hold the transition through the replacement owner's catalog claim."""
    if request.node.callspec.params["scenario"] == "before-stamp":
        yield None
        return
    from test_online_merge_recovery import inject_owner_link_fault

    gate, _ = _PARENT_STOPS.get(
        request.node.callspec.params["scenario"],
        _PARENT_STOPS["replicated-stage"],
    )
    yield from inject_owner_link_fault(gate, request.node.callspec.params, monkeypatch)


@_encrypted_fk_clusters
@pytest.mark.parametrize(
    "scenario",
    [
        "local-parent",
        "remote-parent",
        "both-lost",
        "three-lost",
        "mixed-parents",
        *_PARENT_STOPS,
        pytest.param(
            "before-stamp",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_DEBUG_FK_CRASH") != "1",
                reason="requires the Debug pre-stamp fault injection point",
            ),
        ),
    ],
)
@pytest.mark.usefixtures("_preparation_authority")
def test_encrypted_private_fk_owner_loss(
    private_child_gate, three_by_three_backup_cluster, scenario
):
    from test_backup_restore import _table_directory_stores, _verify_directory_key

    cluster = three_by_three_backup_cluster
    _enroll_with_decoder_check(cluster, minimum=396)
    replicated = scenario.startswith("replicated-")
    parent_only = scenario.startswith("parent-only-")
    stop_phase = (
        _PARENT_STOPS[scenario][1] if scenario in _PARENT_STOPS else "staging_parents"
    )
    remote = not replicated and scenario != "local-parent"
    multiple_parents = scenario in {"three-lost", "mixed-parents"}
    before_stamp = scenario == "before-stamp"
    parent_index = int(remote)
    if remote:
        # Keep the lowest numbered owner cleanly offline until parent placement.
        cluster.data_procs[0].send_signal(signal.SIGTERM)
        assert cluster.data_procs[0].wait(timeout=30) == 0, cluster.debug_logs()
    if cluster.backend == "quepaxa":
        owner = cluster.data_procs[parent_index]
        owner.send_signal(signal.SIGTERM)
        assert owner.wait(timeout=30) == 0, cluster.debug_logs()
        cluster.restart_crashed_node(metadata=False, index=parent_index)
    voter = (
        1
        if cluster.backend == "quepaxa"
        else cluster.metadata_stable_leader_id(timeout_s=30)
    )
    assert voter
    metadata = cluster.metadata_admin_urls[voter - 1]
    node = cluster.data_node_ids[0]
    writer = cluster.data_api_urls[0]

    def ready(node):
        observed = _boot_observation(metadata, node=node)
        if (
            observed
            and observed["registration_current"]
            and observed.get("sql_binding_pq_key_id")
        ):
            boot = observed["record"]
            if boot and boot["phase"] == "ready" and boot["generation"] > 0:
                return observed
        return None

    def placement(node):
        # UNLOGGED placement uses the first eligible owner. A direct lookup
        # alone does not show which ready boot a CREATE would actually use.
        observed = ready(node=node)
        if (
            not observed
            or observed.get("fk_generation_pq_key_id")
            != observed["sql_binding_pq_key_id"]
        ):
            return None
        pin = observed["sql_binding_pq_key_id"]
        assert len(pin) == 32 and any(pin)
        selection = _catalog_read(
            metadata, {"sql_relation_boot_read": {}}, grant="admin"
        )
        if not selection or not selection["registration_current"]:
            return None
        return observed if selection.get("record") == observed["record"] else None

    parent_api = cluster.data_api_urls[parent_index]
    parent_node = cluster.data_node_ids[parent_index]
    # Place the second parent on the third data node while both lower IDs are offline.
    # Track each table separately even when cancellation visits them in a
    # different order than their creation.
    parent_owners = {}
    if multiple_parents:
        owner = cluster.data_procs[parent_index]
        owner.send_signal(signal.SIGTERM)
        assert owner.wait(timeout=30) == 0, cluster.debug_logs()
        other_node = cluster.data_node_ids[2]
        other_api = cluster.data_api_urls[2]
        if cluster.backend == "quepaxa":
            other = cluster.data_procs[2]
            other.send_signal(signal.SIGTERM)
            assert other.wait(timeout=30) == 0, cluster.debug_logs()
            cluster.restart_crashed_node(metadata=False, index=2)
        other_boot = wait_until(lambda: placement(other_node), timeout_s=60)
        assert other_boot, cluster.debug_logs()
        result = _sql(
            cluster,
            "CREATE UNLOGGED TABLE other_parent (id BIGINT PRIMARY KEY)",
            api_url=other_api,
        )
        other_id = int(result["ddl_receipt"]["table_id"])
        _sql(cluster, "INSERT INTO other_parent VALUES (31)", api_url=other_api)
        other_image = _boot_observation(metadata, other_id, node=other_node)[
            "initialized"
        ]
        assert (
            other_image["version"] == 2
            and other_image["identity"]["node_id"] == other_node
            and other_image["boot_generation"] == other_boot["record"]["generation"]
        )
        parent_owners[other_id] = (2, other_boot, other_image, "other_parent", 31)
        cluster.restart_crashed_node(metadata=False, index=parent_index)
    parent_boot = wait_until(lambda: placement(parent_node), timeout_s=60)
    assert parent_boot, cluster.debug_logs()
    created = _sql(
        cluster,
        "CREATE UNLOGGED TABLE lost_parent (id BIGINT PRIMARY KEY)",
        api_url=parent_api,
    )
    parent_id = int(created["ddl_receipt"]["table_id"])
    _sql(cluster, "INSERT INTO lost_parent VALUES (21)", api_url=parent_api)
    parent_image = _boot_observation(metadata, parent_id, node=parent_node)[
        "initialized"
    ]
    assert parent_image["version"] == 2
    assert parent_image["identity"]["node_id"] == parent_node
    assert parent_image["boot_generation"] == parent_boot["record"]["generation"]
    parent_owners[parent_id] = (
        parent_index,
        parent_boot,
        parent_image,
        "lost_parent",
        21,
    )
    if remote:
        # Only the first child process should stop at the signed binding.
        if before_stamp:
            cluster.process_env["ANTFLY_TEST_HOLD_FK_BEFORE_STAMP"] = "1"
        try:
            cluster.restart_crashed_node(metadata=False, index=0)
        finally:
            cluster.process_env.pop("ANTFLY_TEST_HOLD_FK_BEFORE_STAMP", None)
    before = wait_until(lambda: placement(node), timeout_s=60)
    assert before, cluster.debug_logs()
    if replicated:
        # The native parent shares the child's lost boot. The other parent
        # survives on a consensus group and must acknowledge retirement.
        other_api = writer
        other = _sql(
            cluster,
            "CREATE TABLE other_parent (id BIGINT PRIMARY KEY)",
            api_url=other_api,
        )
        other_id = int(other["ddl_receipt"]["table_id"])
        # Replicated placement can outlive the DDL receipt. Wait for a
        # consistent read through the writer before the single seed INSERT.
        assert (
            _sql(cluster, "SELECT id FROM other_parent", api_url=writer)["rows"] == []
        )
        assert (
            _sql(cluster, "INSERT INTO other_parent VALUES (31)", api_url=other_api)[
                "rows_affected"
            ]
            == 1
        )
    extra_column = "other_id BIGINT, " if multiple_parents or replicated else ""
    extra_fk = (
        ", CONSTRAINT other_fk FOREIGN KEY (other_id) REFERENCES other_parent(id)"
        if multiple_parents or replicated
        else ""
    )
    statement = (
        "CREATE UNLOGGED TABLE lost_child (id BIGINT PRIMARY KEY, "
        f"parent_id BIGINT, {extra_column}CONSTRAINT lost_fk FOREIGN KEY (parent_id) REFERENCES lost_parent(id){extra_fk})"
    )
    _sql(cluster, statement, api_url=writer)

    # A fast worker can publish the child between the work read and SIGKILL.
    # Wait for an actual rejected receipt, then verify that the signed image
    # stays private across the crash. Never replay the CREATE to catch a race.
    if private_child_gate is not None:
        assert wait_until(private_child_gate.observed, timeout_s=30), (
            cluster.debug_logs()
        )

    def private_child():
        work = _catalog_read(metadata, {"fk_initial_create_work": 0})
        if before_stamp and work:
            assert work["phase"] == "provisioning_child", work["phase"]
            state = _catalog_read(
                metadata, {"fk_initial_create_status": work["child_table_id"]}
            )
            return (
                work["child_table_id"]
                if state and state.get("native_initialized")
                else None
            )
        if work and work["phase"] == stop_phase:
            return work["child_table_id"]
        return None

    child = wait_until(private_child, timeout_s=30, interval_s=0.03)
    assert child, cluster.debug_logs()
    owner = cluster.data_procs[parent_index if parent_only else 0]
    owner.kill()
    assert owner.wait(timeout=15) == -signal.SIGKILL
    query = {"fk_initial_create_status": child}
    job = _catalog_read(metadata, query)
    if private_child_gate is not None:
        assert job["phase"] == stop_phase
        assert job["native_initialized"] and job["plan"]["track_native_lifetime"]
        if stop_phase == "staging_parents":
            assert not job["parent_staged"]
        else:
            count = sum(len(p["ranges"]) for p in job["plan"]["parents"])
            assert len(job["parent_staged"]) == len(job["parent_activated"]) == count
            if stop_phase == "publishing_child":
                assert (
                    len(job["parent_acknowledged"]) == count and job["child_released"]
                )
            else:
                assert not job["parent_acknowledged"]
        if parent_only:
            _recover_private_parent(
                cluster,
                job,
                metadata,
                parent_boot,
                before,
                private_child_gate,
                statement,
            )
            return
    pending_tables = [parent["table"]["table_id"] for parent in job["plan"]["parents"]]
    assert set(pending_tables) == set(parent_owners) | (
        {other_id} if replicated else set()
    )
    lost_count = {"both-lost": 1, "three-lost": 2, "mixed-parents": 1}.get(scenario, 0)
    lost_tables = pending_tables[:lost_count]
    for table_id in lost_tables:
        parent = cluster.data_procs[parent_owners[table_id][0]]
        parent.kill()
        assert parent.wait(timeout=15) == -signal.SIGKILL
    image = job["native_initialized"]
    if before_stamp:
        assert job["phase"] == "provisioning_child"
        assert not job["child_provisioned"] and not job["parent_staged"]
        assert image["binding"]["schema_version"] == 0
    assert image["version"] == 2 and image["identity"]["node_id"] == node
    group = job["plan"]["child_ranges"][0]["group_id"]
    root = cluster.data_volumes[0] / f"data-{node}-replicas"
    identity = (root / "root_identity.checkpoint").read_bytes()
    keyring = cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    directory, binding = _table_directory_stores(
        root, group, identity, cluster.backend
    )[0]
    _verify_directory_key(
        cluster.cli_binary,
        directory,
        binding,
        keyring,
        json.loads(Path(keyring).read_text())["active"],
    )

    def crash_child():
        process = cluster.data_procs[0]
        process.kill()
        assert process.wait(timeout=15) == -signal.SIGKILL
        journal = _committed_private_retirement(root, job)
        assert directory.is_dir()
        return journal

    trash = _block_retirement_rename(root)
    # Pause the surviving parent so no worker can obtain its retirement
    # receipt. Neither the hidden group nor its journal can disappear.
    with ExitStack() as held:
        for table_id in pending_tables:
            if not remote or table_id in lost_tables:
                continue
            parent_process = cluster.data_procs[parent_owners[table_id][0]]
            parent_process.send_signal(signal.SIGSTOP)
            held.callback(parent_process.send_signal, signal.SIGCONT)
        _restart_private_fk_owner(cluster, 0, metadata, before, private_child_gate)
        if remote:

            def canceling():
                state = _catalog_read(metadata, query)
                return state if state and state["phase"] == "canceling" else None

            blocked = wait_until(canceling, timeout_s=45)
            assert blocked, cluster.debug_logs()
            assert blocked["native_initialized"] == image
            assert not blocked["parent_canceled"]
            assert "lost_parent_boots" not in blocked
            assert directory.is_dir()
            _require_recovering_fk_owner(metadata, node, before)
            # Crash with an outstanding receipt. The recovered child must
            # neither forget its journal nor adopt the old private image.
            _committed_private_retirement(root, job, wait=True)
            waiting = crash_child()
            cluster.restart_crashed_node(metadata=False, index=0)

            def recovering():
                current = _boot_observation(metadata, node=node)
                record = (current or {}).get("record")
                return (
                    record
                    and record["phase"] == "recovering"
                    and record["generation"] > blocked["lost_native_boot"]["generation"]
                )

            assert wait_until(recovering, timeout_s=30), cluster.debug_logs()
            assert wait_until(canceling, timeout_s=30) == blocked
            assert waiting.is_file() and directory.is_dir()
            for count, table_id in enumerate(lost_tables, start=1):
                cluster.restart_crashed_node(
                    metadata=False, index=parent_owners[table_id][0]
                )
                if count < len(pending_tables):
                    # One authenticated loss cannot release another owner's ranges.
                    def partial(expected=count):
                        state = canceling()
                        if (
                            state
                            and len(state.get("lost_parent_boots", [])) == expected
                        ):
                            return state
                        return None

                    progress = wait_until(partial, timeout_s=45)
                    assert progress, cluster.debug_logs()
                    assert [
                        loss["table_id"] for loss in progress["lost_parent_boots"]
                    ] == pending_tables[:count]
                    assert not progress["parent_canceled"]
                    assert progress["native_initialized"] == image
                    assert waiting.is_file() and directory.is_dir()
                    _require_recovering_fk_owner(metadata, node, before)
    after = _wait_for_ready_fk_owner(metadata, node, before)
    assert after, cluster.debug_logs()
    assert after["record"]["unclean_restart"]
    assert before["sql_binding_pq_key_id"] == after["sql_binding_pq_key_id"]
    terminal = _catalog_read(metadata, query)
    assert terminal["phase"] == "canceled"
    if before_stamp:
        assert terminal["lost_native_boot"]["phase"] == "provisioning_child"
        assert not terminal["child_provisioned"]
    if remote:
        assert terminal["lost_native_boot"] == blocked["lost_native_boot"]
    if not lost_tables:
        assert "lost_parent_boots" not in terminal
    if remote:
        assert {receipt["group_id"] for receipt in terminal["parent_canceled"]} == {
            owner_range["group_id"]
            for parent in job["plan"]["parents"]
            if parent["table"]["table_id"] not in lost_tables
            for owner_range in parent["ranges"]
        }
    elif replicated:
        assert terminal["lost_native_boot"]["phase"] == stop_phase
        (survivor,) = (
            p for p in job["plan"]["parents"] if p["table"]["table_id"] == other_id
        )
        assert not survivor["table"].get("sql_persistence")
        expected = {r["group_id"] for r in survivor["ranges"]}
        assert (
            expected
            and {r["group_id"] for r in terminal["parent_canceled"]} == expected
        )
        assert all(any(r["digest"]) for r in terminal["parent_canceled"])
    else:
        assert not terminal["parent_canceled"]
    assert (
        terminal["lost_native_boot"]["physical_root_incarnation"]
        == image["binding"]["physical_root_incarnation"]
    )
    pending = crash_child()
    if remote or replicated:
        # Lose the entire warm catalog while the canceled group and its
        # committed retirement journal still await the next child boot.
        cluster.restart_cold_majority(metadata=True, voters=(0, 1))
        recovered = (
            1
            if cluster.backend == "quepaxa"
            else cluster.metadata_stable_leader_id(timeout_s=30)
        )
        assert recovered, cluster.debug_logs()
        metadata = cluster.metadata_admin_urls[recovered - 1]
        assert (
            wait_until(lambda: _catalog_read(metadata, query), timeout_s=45) == terminal
        ), cluster.debug_logs()
        cluster.restart_crashed_node(metadata=True, index=2)
    trash.unlink()
    cluster.restart_crashed_node(metadata=False, index=0)
    replayed = _wait_for_ready_fk_owner(metadata, node, after)
    assert replayed and replayed["record"]["unclean_restart"], cluster.debug_logs()
    assert replayed["sql_binding_pq_key_id"] == before["sql_binding_pq_key_id"]
    assert _catalog_read(metadata, query) == terminal
    assert wait_until(lambda: not pending.exists(), timeout_s=30), cluster.debug_logs()
    assert wait_until(lambda: not directory.parent.exists(), timeout_s=30), (
        cluster.debug_logs()
    )
    losses = terminal.get("lost_parent_boots", [])
    assert [loss["table_id"] for loss in losses] == lost_tables
    for table_id, (index, old_boot, old_image, name, row) in parent_owners.items():
        owner_node = cluster.data_node_ids[index]
        if table_id in lost_tables:
            loss = losses[lost_tables.index(table_id)]
            recovered_parent = _wait_for_ready_fk_owner(metadata, owner_node, old_boot)
            assert recovered_parent and recovered_parent["record"]["unclean_restart"], (
                cluster.debug_logs()
            )
            assert (
                recovered_parent["sql_binding_pq_key_id"]
                == old_boot["sql_binding_pq_key_id"]
            )
            assert loss["generation"] == recovered_parent["record"]["generation"]
            assert loss["claim_digest"] == recovered_parent["record"]["claim_digest"]
            assert any(loss["image_digest"])
        elif remote:
            assert ready(node=owner_node)["record"] == old_boot["record"]
            assert (
                _boot_observation(metadata, table_id, node=owner_node)["initialized"]
                == old_image
            )
        surviving = remote and table_id not in lost_tables
        assert _sql(cluster, f"SELECT id FROM {name}", api_url=writer)["rows"] == (
            [[str(row)]] if surviving else []
        )
        if remote and not surviving:
            _sql(
                cluster,
                f"INSERT INTO {name} VALUES ({row})",
                api_url=cluster.data_api_urls[index],
            )
    if replicated:
        assert _sql(cluster, "SELECT id FROM other_parent", api_url=writer)["rows"] == [
            ["31"]
        ]
        _sql(cluster, "INSERT INTO lost_parent VALUES (21)", api_url=writer)
    creation = _sql(cluster, statement, api_url=writer)
    receipt = creation.get("ddl_receipt") or creation.get("catalog_receipt") or {}
    observations = Counter()
    replacement = _wait_for_public_fk_table_id(
        writer,
        "lost_child",
        replacement=(child, "lost_fk"),
        observations=observations,
    )
    assert replacement, (
        f"replacement publication timed out, receipt={receipt.get('state')}, "
        f"reads={dict(observations)}\n{cluster.debug_logs()}"
    )
    if remote or replicated:
        assert wait_until(
            lambda: _single_range_enforced(writer, "lost_child"), timeout_s=30
        ), cluster.debug_logs()
        suffix = ", 31" if multiple_parents or replicated else ""
        assert (
            _sql(
                cluster,
                f"INSERT INTO lost_child VALUES (1, 21{suffix})",
                api_url=writer,
            )["rows_affected"]
            == 1
        )
        _reject_fk_mutations(
            cluster,
            writer,
            parent_api,
            f"INSERT INTO lost_child VALUES (2, 22{suffix})",
            "DELETE FROM lost_parent WHERE id = 21",
        )
        if multiple_parents or replicated:
            _reject_fk_mutations(
                cluster,
                writer,
                other_api,
                "INSERT INTO lost_child VALUES (3, 21, 32)",
                "DELETE FROM other_parent WHERE id = 31",
            )
        assert _sql(cluster, "SELECT parent_id FROM lost_child", api_url=writer)[
            "rows"
        ] == [["21"]]


def _recover_private_parent(cluster, job, metadata, old_boot, healthy, gate, statement):
    """A current child must never claim a boot loss to free its parent."""
    from test_backup_restore import _table_directory_stores, _verify_directory_key

    survivor, parent_node = cluster.data_node_ids[:2]
    writer, parent_api = cluster.data_api_urls[:2]
    pid = cluster.data_procs[0].pid
    child_id = job["plan"]["child"]["table_id"]
    query = {"fk_initial_create_status": child_id}
    (parent,) = job["plan"]["parents"]
    parent_id = parent["table"]["table_id"]
    assert parent["table"]["sql_persistence"]["owner_node_id"] == parent_node
    assert job["native_initialized"]["identity"]["node_id"] == survivor
    root = cluster.data_volumes[1] / f"data-{parent_node}-replicas"
    identity = (root / "root_identity.checkpoint").read_bytes()
    ring = cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    for span in parent["ranges"]:
        primary, binding = _table_directory_stores(
            root, span["group_id"], identity, cluster.backend
        )[0]
        _verify_directory_key(
            cluster.cli_binary,
            primary,
            binding,
            ring,
            json.loads(Path(ring).read_text())["active"],
        )

    after = _restart_private_fk_owner(cluster, 1, metadata, old_boot, gate)
    published = job["phase"] == "publishing_child"

    def terminal(budget):
        state = _catalog_read(metadata, query, timeout_s=budget)
        if not state:
            return None
        assert state["plan_digest"] == job["plan_digest"]
        assert not state.get("lost_native_boot")
        if state["phase"] in {"published", "canceled"}:
            return state
        return None

    settled = _wait_for_fk_read(terminal, timeout_s=90, request_limit=4)
    assert settled, cluster.debug_logs()
    assert settled["phase"] == ("published" if published else "canceled")
    assert not settled.get("native_initialized")
    assert not settled.get("lost_native_boot")
    if published:
        assert not settled.get("parent_retirement")
        assert not settled.get("lost_parent_boots") and settled["child_released"]
    else:
        assert settled["parent_retirement"] == {
            "phase": job["phase"],
            "physical_root_incarnation": job["native_initialized"]["binding"][
                "physical_root_incarnation"
            ],
        }
        (loss,) = settled["lost_parent_boots"]
        assert loss["table_id"] == parent_id
        assert loss["claim_digest"] == after["claim_digest"]
        assert loss["generation"] == after["generation"] and any(loss["image_digest"])
        assert not settled["parent_canceled"]
        assert len(settled["child_canceled"]) == 1
        assert not settled["child_released"]

    def parent_ready():
        state = _replacement_boot(
            metadata, parent_node, old_boot, require_fk=not published
        )
        if not state or state["phase"] != "ready":
            return False
        assert state["generation"] == after["generation"]
        if published:
            return True
        # A ready boot alone does not establish that the surviving gateway
        # can reach the replacement's signed binding and enforced primary key.
        return _single_range_enforced(writer, "lost_parent")

    assert wait_until(parent_ready, timeout_s=90), cluster.debug_logs()
    assert cluster.data_procs[0].pid == pid and cluster.data_procs[0].poll() is None
    checked = _boot_observation(metadata, node=survivor)
    assert checked["record"] == healthy["record"]
    assert checked["sql_binding_pq_key_id"] == healthy["sql_binding_pq_key_id"]
    assert _sql(cluster, "SELECT id FROM lost_parent", api_url=parent_api)["rows"] == []
    if not published:
        # Collect the remote read through the same gateway as the new FK plan.
        assert _sql(cluster, "SELECT id FROM lost_parent", api_url=writer)["rows"] == []
        result = _sql(cluster, statement, api_url=writer)
        assert int(result["ddl_receipt"]["table_id"]) != child_id
    assert wait_until(
        lambda: _single_range_enforced(writer, "lost_child"), timeout_s=60
    ), cluster.debug_logs()
    assert (
        _sql(cluster, "INSERT INTO lost_parent VALUES (22)", api_url=parent_api)[
            "rows_affected"
        ]
        == 1
    )
    assert (
        _sql(cluster, "INSERT INTO lost_child VALUES (1, 22)", api_url=writer)[
            "rows_affected"
        ]
        == 1
    )
    _reject_fk_mutations(
        cluster,
        writer,
        parent_api,
        "INSERT INTO lost_child VALUES (2, 21)",
        "DELETE FROM lost_parent WHERE id = 22",
    )
    assert _sql(cluster, "SELECT parent_id FROM lost_child", api_url=writer)[
        "rows"
    ] == [["22"]]


def _rewrap_replacement_primaries(cluster, node, groups):
    from test_backup_restore import (
        _assert_independent_journals,
        _audit_rotated_copies,
        _check_voter_fleet,
        _prepare_rotated_recovery,
        _raft_wal_directories,
        _rewrap_stopped_groups,
        _verify_directory_key,
    )

    replica = cluster.root / f"data-{node}-replicas"
    identity = (replica / "root_identity.checkpoint").read_bytes()
    setting = f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"
    old = cluster.process_env[setting]
    new = cluster.root / f"replacement-{node}.json"
    new.touch(mode=0o600)
    new.write_text(
        json.dumps(
            {"active": "next", "keys": [{"id": "next", "key": os.urandom(32).hex()}]}
        )
    )
    stores, invoke = _rewrap_stopped_groups(cluster, replica, groups, old, new)
    assert len({row["store_id"] for row in stores.values()}) == 5
    inventory = json.loads(invoke("--inventory-profile", "rotated"))
    assert {
        row["sha256"] for row in inventory["copies"] if row["format"] == "directory_key"
    } == {store["sha256"] for store in stores.values()}
    copies = inventory["copies"]
    roots = [
        Path(row["path"]).parent
        for row in copies
        if row["format"] == "directory_key"
        and Path(row["path"]).parent.name != "change_journal"
    ]
    assert len(roots) == 3
    markers = {
        Path(row["path"]).parent
        for row in copies
        if row.get("kind") == "unlogged_protection"
    }
    (cache,) = markers.intersection(roots)
    assert markers == {cache, cache / "change_journal"}
    manifest, report = _audit_rotated_copies(cluster, copies, roots, new, "next")
    _assert_independent_journals(
        copies, {row["ref"]: row for row in report["copies"]}, unlogged=cache
    )
    dependencies = _check_voter_fleet(
        manifest, roots, report, ["next"], 1, rotated=True
    )
    assert len(dependencies["scopes"][0]["resources"]) == len(copies)
    for row in copies:
        if row.get("kind") not in ("unlogged_protection", "wal_protection"):
            continue
        other = (
            "wal_protection"
            if row["kind"] == "unlogged_protection"
            else "unlogged_protection"
        )
        wrong_mode = subprocess.run(
            [
                cluster.cli_binary,
                "storage",
                "verify-directory-manifest",
                row["path"],
                row["envelope"],
                row["owner"],
                new,
                other,
                "0",
                "0",
            ],
            capture_output=True,
            timeout=30,
        )
        assert wrong_mode.returncode == 1, wrong_mode.stderr
        assert b"AuthenticationFailed" in wrong_mode.stderr, wrong_mode.stderr
    if cluster.backend == "raft":
        ((directory, owner),) = _raft_wal_directories(
            replica, node, groups[:1], identity
        )
        ring = Path(cluster.process_env["ANTFLY_RAFT_WAL_KEYRING"])
        _verify_directory_key(
            cluster.cli_binary,
            directory,
            owner,
            ring,
            json.loads(ring.read_text())["active"],
        )
        _verify_directory_key(cluster.cli_binary, directory, owner, new, None)
        _verify_directory_key(cluster.cli_binary, directory, owner + "0", ring, None)
    return setting, str(new), _prepare_rotated_recovery(cluster, copies, roots, new)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _protected_voter("raft", auth_enabled=True, data_voters=4, owner_volume=True),
        _protected_voter(
            "quepaxa",
            auth_enabled=True,
            data_voters=4,
            owner_volume=True,
            repair_placements=True,
        ),
    ],
    indirect=True,
)
def test_enrolled_owner_becomes_encrypted_replacement_voter(
    three_by_three_backup_cluster,
):
    from recovery_files import assert_voter_no_cleartext
    from test_backup_restore import (
        _assert_local_rows_at,
        _batch_cluster_docs_when_writable,
        _create_cluster_table_when_admitted,
    )

    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    table = "replicated_docs"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        (group,) = topology[1]

        def roster(snapshot):
            return {
                int(intent["record"]["local_node_id"])
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            }

        original = roster(cluster.last_metadata_snapshots[0])
        (incoming,) = set(cluster.data_node_ids) - original
        index = cluster.data_node_ids.index(incoming)
        writer = cluster.data_api_urls[index]
        docs = {"before": {"body": os.urandom(32).hex()}}
        _batch_cluster_docs_when_writable(cluster, session, table, inserts=docs)

        def close_owner(slot=index):
            owner = cluster.data_procs[slot]
            owner.send_signal(signal.SIGTERM)
            assert owner.wait(timeout=30) == 0, cluster.debug_logs()

        def observe(table_id=None, phase="ready"):
            def current():
                value = _boot_observation(
                    cluster.metadata_admin_urls[leader - 1], table_id, node=incoming
                )
                if (
                    not value
                    or not value["registration_current"]
                    or not value.get("record")
                ):
                    return None
                return value if value["record"]["phase"] == phase else None

            value = wait_until(current, timeout_s=30, interval_s=0.25)
            assert value, cluster.debug_logs()
            return value

        leader = (
            1
            if cluster.backend == "quepaxa"
            else cluster.metadata_stable_leader_id(timeout_s=30)
        )
        assert leader
        if cluster.backend == "quepaxa":
            # The pre-enrollment process predates the SQL boot protocol.
            # Register under the new policy before testing a clean close.
            close_owner()
            cluster.restart_crashed_node(metadata=False, index=index)
        first_boot = observe()
        first_pin = bytes(first_boot["sql_binding_pq_key_id"])
        assert len(first_pin) == 32 and any(first_pin)
        close_owner()
        closed = observe(phase="clean")
        assert closed["record"]["generation"] == first_boot["record"]["generation"]
        cluster.restart_crashed_node(metadata=False, index=index)
        assert bytes(observe()["sql_binding_pq_key_id"]) == first_pin
        # UNLOGGED creation selects the lowest ready boot. Drain lower
        # numbers before DDL, then rejoin every original replica before
        # requesting a change to the data voter roster.
        for lower in range(index):
            close_owner(lower)
        result = _sql(
            cluster,
            "CREATE UNLOGGED TABLE local_cache (id BIGINT PRIMARY KEY)",
            api_url=writer,
        )
        cache_id = int(result["ddl_receipt"]["table_id"])
        _sql(cluster, "INSERT INTO local_cache VALUES (27)", api_url=writer)
        pin = bytes(observe()["sql_binding_pq_key_id"])
        assert len(pin) == 32 and any(pin)
        receipt = observe(cache_id)["initialized"]
        assert receipt["kind"] == "initialized" and receipt["version"] == 2

        assert receipt["binding"]["descriptor"]["owner_node_id"] == incoming
        if index:
            cluster.restart_crashed_nodes(metadata=False, indices=range(index))
            assert wait_until(
                lambda: (
                    cluster.fully_replicated_topology(
                        table, shard_count=1, replica_count=3
                    )
                    == topology
                ),
                timeout_s=60,
            ), cluster.debug_logs()

        # Drain the incumbent leader. Only a retained voter can grant
        # the encrypted snapshot to the learner, even before promotion.
        outgoing = (
            max(original)
            if cluster.backend == "quepaxa"
            else int(cluster.wait_for_group_leader(group)["leader_store_id"])
        )
        assert outgoing in original
        response = requests.put(
            f"{cluster.metadata_admin_urls[leader - 1]}/internal/v1/nodes/{outgoing}/shutdown",
            headers=internal_service_headers(),
            json={"type": "remove", "reason": "e2e"},
            timeout=10,
        )
        assert response.status_code == 202, response.text
        successors = original - {outgoing} | {incoming}

        def replaced():
            cluster.assert_processes_alive()
            snapshots = cluster.metadata_snapshots()
            if not all(s and roster(s) == successors for s in snapshots):
                return False
            if cluster.backend == "quepaxa":
                # The incoming replica has no epoch-one admission file.
                if not all(
                    (
                        cluster.root
                        / f"data-{n}-replicas"
                        / f"quepaxa-data-admitted-{group}-epoch-2"
                    ).is_file()
                    for n in successors
                ):
                    return False
            elif not all(
                intent["serving_state"] == "serving"
                for snapshot in snapshots
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            ):
                return False
            status = requests.get(
                f"{cluster.metadata_admin_urls[leader - 1]}/internal/v1/nodes/{outgoing}/shutdown",
                headers=internal_service_headers(),
                timeout=5,
            )
            if status.status_code == 503:
                return False
            status.raise_for_status()
            return status.json()["safe_to_terminate"]

        assert wait_until(replaced, timeout_s=90), (
            outgoing,
            incoming,
            [
                [
                    (i["record"]["local_node_id"], i["serving_state"])
                    for i in snapshot["placement_intents"]
                    if int(i["record"]["group_id"]) == group
                ]
                for snapshot in cluster.last_metadata_snapshots
                if snapshot
            ],
            cluster.debug_logs(),
        )
        snapshot = cluster.last_metadata_snapshots[0]
        _assert_local_rows_at(
            cluster, snapshot, [cluster.data_urls[index]], topology, docs
        )
        assert observe(cache_id)["initialized"] == receipt
        close_owner()
        observe(phase="clean")
        survivor = min(original - {outgoing})
        for i, proc in enumerate(cluster.data_procs):
            if i != index:
                proc.kill()
                proc.wait(timeout=10)
        # Rotate only the incoming replica. Neither primary nor change
        # journal can fall back to the original key during quorum recovery.
        setting, new, cold_plan = _rewrap_replacement_primaries(
            cluster, incoming, (group, receipt["binding"]["shard_id"])
        )
        live = (index, cluster.data_node_ids.index(survivor))
        cluster.restart_crashed_node(metadata=False, index=live[1])
        with pytest.MonkeyPatch.context() as keys:
            keys.setitem(cluster.process_env, setting, new)
            cluster.restart_crashed_node(metadata=False, index=index)
        boot = observe()
        assert bytes(boot["sql_binding_pq_key_id"]) == pin
        assert not boot["record"]["unclean_restart"]
        adopted = observe(cache_id)["initialized"]
        assert adopted["kind"] == "adopted" and adopted["version"] == 2
        assert (
            adopted["binding"]["physical_root_incarnation"]
            == receipt["binding"]["physical_root_incarnation"]
        )
        assert _sql(cluster, "SELECT id FROM local_cache", api_url=writer)["rows"] == [
            ["27"]
        ]
        fresh = {"after": {"body": os.urandom(32).hex()}}
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=fresh,
            api_url=writer,
            offline_data=tuple(i for i in range(4) if i not in live),
        )
        _assert_local_rows_at(
            cluster,
            snapshot,
            [cluster.data_urls[i] for i in live],
            topology,
            docs | fresh,
        )
        from test_backup_restore import _verify_rotated_voters

        _verify_rotated_voters(cluster, cold_plan, Path(new), {incoming})
        close_owner()
        markers = [item["body"].encode() for item in (docs | fresh).values()]
        markers += [base64.b64encode(item) for item in markers]
        assert_voter_no_cleartext(cluster.root, incoming, markers)
