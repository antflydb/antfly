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

"""Approve only the store roots created by the local cluster fixture."""

import json
import re
import subprocess
import time
from urllib.parse import urlsplit

import requests
from conftest import (
    ANTFLY_PUBLIC_API_ROOT,
    AUTH_BOOTSTRAP_PASSWORD,
    raise_if_server_process_exited,
)


def store_root_proof(command):
    # This runs before the workload. Preserve the reason a fresh owner was
    # unavailable without logging a proof, path, key or command arguments.
    result = subprocess.run(command, capture_output=True, text=True, timeout=15)
    if result.returncode:
        code = "unclassified"
        try:
            detail = json.loads(result.stderr)["error"]["code"]
            if isinstance(detail, str) and re.fullmatch(
                r"[A-Z][A-Za-z0-9_]{0,79}", detail
            ):
                code = detail
        except (KeyError, TypeError, ValueError):
            pass
        raise AssertionError(
            f"store-root proof failed before enrollment: exit={result.returncode} code={code}"
        )
    return json.loads(result.stdout)


def registered_local_incarnation(server, *, timeout_s=15.0):
    # The HTTP listener precedes the first control-loop registration. Only a
    # live record with a physical root and verifier can supply a proof. The
    # proof itself must still succeed once, without retries or key creation.
    deadline = time.monotonic() + timeout_s
    incarnation = None
    while (remaining := deadline - time.monotonic()) > 0:
        raise_if_server_process_exited(server)
        response = requests.get(
            f"{server.metadata_admin_url}/metadata/v1/admin/snapshot",
            timeout=min(5, remaining),
        )
        response.raise_for_status()
        snapshot = response.json()
        current = snapshot["status"]["metadata_incarnation"]
        if incarnation is not None and current != incarnation:
            raise AssertionError("local metadata incarnation changed before enrollment")
        incarnation = current
        stores = [
            store for store in snapshot.get("stores") or [] if store["store_id"] == 2
        ]
        if stores:
            if len(stores) != 1 or stores[0]["node_id"] != 2:
                raise AssertionError("unexpected owner of local store 2")
            store = stores[0]
            if (
                store["live"]
                and store["reporter_incarnation"]
                and store["replica_root_incarnation"]
                and any(store["replica_root_public_key"])
            ):
                raise_if_server_process_exited(server)
                return current
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    raise AssertionError(
        "local store 2 did not advertise a signing identity before enrollment"
    )


def enroll_local_root(server):
    """The listener may be ready before the owner has registered its identity."""
    assert server.metadata_auth_enabled or server.auth_enabled
    assert server.host == "127.0.0.1" and server.metadata_admin_url
    assert server.replica_root == server.root / "data-replicas"
    assert server.metadata_admin_url == f"http://127.0.0.1:{server.metadata_admin_port}"
    if server.metadata_auth_enabled:
        url = server.metadata_admin_url + ANTFLY_PUBLIC_API_ROOT
    else:
        assert (
            server.api_url == f"http://127.0.0.1:{server.port}{ANTFLY_PUBLIC_API_ROOT}"
        )
        url = server.api_url
    identity = registered_local_incarnation(server)
    command = [
        server.binary,
        "internal",
        "store-root",
        "proof",
        "--replica-root-dir",
        str(server.replica_root),
        "--metadata-incarnation",
        identity,
        "--node-id",
        "2",
        "--store-id",
        "2",
    ]
    proof = store_root_proof(command)
    enroll_store_root_once(requests, url, proof)


def enroll_store_root_once(
    client, api_url, proof, *, timeout_s=30.0, resolve_api_url=None
):
    """Retry proven non-application and confirm the exact identity through status."""
    identity = proof["identity"]
    started = time.monotonic()
    deadline = started + timeout_s
    history = []

    def record(phase, target, result):
        # A final status timeout must not obscure the admission response.
        # Do not include the enrollment proof, credentials or response body.
        if isinstance(result, requests.Response):
            outcome = result.headers.get("X-Antfly-Raft-Mutation-Outcome")
            label = f"{result.status_code}/{outcome}" if outcome else result.status_code
        else:
            label = type(result).__name__
        elapsed = time.monotonic() - started
        history.append(f"{elapsed:.2f}s {phase}@{urlsplit(target).port}={label}")

    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def current_url(remaining):
        if resolve_api_url is None:
            return api_url
        try:
            return resolve_api_url(remaining)
        except (requests.Timeout, requests.ConnectionError):
            return None

    # A missing or ambiguous reply switches to observation. Only the
    # authority's explicit non-application outcome permits another POST.
    not_applied = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if not_applied is not None:
                raise AssertionError(
                    f"store-root enrollment was not applied: HTTP {not_applied.status_code}"
                )
            raise AssertionError("store-root enrollment route unavailable")
        target = current_url(remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            continue
        if target is None:
            time.sleep(min(0.1, remaining))
            continue
        try:
            response = client.post(
                f"{target}/store-roots/enroll",
                json=proof,
                auth=auth,
                timeout=min(5.0, remaining),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            record("enroll", target, error)
            response = None
            break
        record("enroll", target, response)
        if (
            response.status_code != 503
            or response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            != "not-applied-v1"
        ):
            break
        not_applied = response
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    if response is not None:
        if response.ok:
            if response.json() != identity:
                raise AssertionError(
                    "store-root enrollment returned a different identity"
                )
            assert time.monotonic() <= deadline, (
                "store-root enrollment response exceeded deadline"
            )
        else:
            try:
                failure = response.json()
            except ValueError:
                failure = response.text.strip()
            uncertain = (
                failure == "MetadataMutationOutcomeUnknown"
                if isinstance(failure, str)
                else isinstance(failure, dict)
                and any(
                    failure.get(key) == "MetadataMutationOutcomeUnknown"
                    for key in ("code", "error")
                )
            )
            if response.status_code != 503 or not uncertain:
                raise AssertionError(
                    f"store-root enrollment failed: HTTP {response.status_code}"
                )
    while (remaining := deadline - time.monotonic()) > 0:
        target = current_url(remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if target is None:
            time.sleep(min(0.1, remaining))
            continue
        try:
            status = client.post(
                f"{target}/store-roots/enrollment-status",
                json=identity,
                auth=auth,
                timeout=min(5.0, remaining),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            record("status", target, error)
        else:
            record("status", target, status)
            if status.ok:
                if status.json() != identity:
                    raise AssertionError(
                        "store-root status returned a different identity"
                    )
                assert time.monotonic() <= deadline, (
                    "store-root enrollment observation exceeded deadline"
                )
                return
            # A conflicting identity or authorization error is permanent.
            assert status.status_code in (404, 503, 504), history
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise AssertionError(
        f"store-root enrollment was not confirmed for node={identity.get('node_id')}: "
        + ", ".join(history)
    )
