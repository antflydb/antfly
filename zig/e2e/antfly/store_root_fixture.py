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
from urllib3.util import Timeout

from conftest import (
    ANTFLY_PUBLIC_API_ROOT,
    AUTH_BOOTSTRAP_PASSWORD,
    REPO_ROOT,
    internal_service_headers,
    raise_if_server_process_exited,
    setting_authority_header,
)
from helpers import wait_until


def store_root_proof(command, *, cwd=None):
    # This runs before the workload. Preserve the reason a fresh owner was
    # unavailable without logging a proof, path, key or command arguments.
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=15, cwd=cwd
    )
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


def registered_store_root(snapshot, node_id):
    """Check the one-store-per-node local fixtures before signing a proof."""
    stores = [
        store for store in snapshot.get("stores") or [] if store["store_id"] == node_id
    ]
    if not stores:
        return False
    if len(stores) != 1 or stores[0]["node_id"] != node_id:
        raise AssertionError(f"unexpected owner of local store {node_id}")
    store = stores[0]
    return bool(
        store["live"]
        and store["reporter_incarnation"]
        and store["replica_root_incarnation"]
        and any(store["replica_root_public_key"])
    )


def local_store_proof(binary, root, node_id, incarnation, *, cwd=None):
    return store_root_proof(
        [
            binary,
            "internal",
            "store-root",
            "proof",
            "--replica-root-dir",
            str(root),
            "--metadata-incarnation",
            incarnation,
            "--node-id",
            str(node_id),
            "--store-id",
            str(node_id),
        ],
        cwd=cwd,
    )


def volume_store_proof(binary, volume, node_id, incarnation):
    return local_store_proof(
        binary, volume / f"data-{node_id}-replicas", node_id, incarnation, cwd=REPO_ROOT
    )


_DISPATCH_REFUSAL = (
    b'{"error":"REQUEST_DISPATCH_UNAVAILABLE","message":"request was not dispatched"}'
)
_ROOT_OUTCOME = "X-Antfly-Raft-Mutation-Outcome"


def _root_retry_proven(response):
    # Match the internal catalog client. A leader hint alone is not a
    # non-admission receipt. Duplicate outcome headers are joined by
    # requests and cannot equal a single, canonical outcome.
    if response.status_code != 503:
        return False
    outcome = response.headers.get(_ROOT_OUTCOME)
    if outcome == "not-applied-v1":
        return True
    if outcome is None:
        return response.content == _DISPATCH_REFUSAL
    if outcome != "not-proposed-v1":
        return False
    # A lost quorum can stop the request at preflight, or the owner can
    # prove it was rejected before the first proposal. Keep unsupported
    # protocols, permission errors and other terminal failures visible.
    return response.content in (
        b"metadata authority unavailable",
        b"MetadataTopologyNotSubmitted",
        b"NotLeader",
        b"ProposalDropped",
        b"LeaderTransferInProgress",
        b"MetadataLinearizableReadTimeout",
        b"MetadataSnapshotHeadMismatch",
        b"MetadataSnapshotUnavailable",
        b"ReconcileLeaseNotHeld",
        b"NativeRestoreIdentityProtocolUnavailable",
    )


def enroll_internal_store_root(proof, authorities, debug_logs):
    # Keep the CLI representation intact. Internal identity and Ed25519
    # fields are byte arrays, while the ML-DSA binding stays hexadecimal.
    assert proof.get("replaces_root") is None
    identity = dict(proof["identity"])
    identity["root_incarnation"] = int(identity["root_incarnation"])
    identity["public_key"] = list(bytes.fromhex(identity["public_key"]))
    if "pq_key_id" in identity:
        identity["pq_key_id"] = list(bytes.fromhex(identity["pq_key_id"]))
    proof = dict(
        proof, identity=identity, signature=list(bytes.fromhex(proof["signature"]))
    )
    deadline = time.monotonic() + 45

    def call(voter, query):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise requests.Timeout("store root enrollment deadline expired")
        body = json.dumps(query).encode()
        return requests.post(
            f"{voter}/internal/v1/system-catalog",
            data=body,
            headers={
                **internal_service_headers(),
                **setting_authority_header(body, "admin"),
                "Content-Type": "application/json",
                "X-Antfly-Raft-Mutation-Remaining-Ms": str(
                    max(1, min(5000, int(remaining * 1000)))
                ),
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
            timeout=min(6, remaining),
            allow_redirects=False,
        )

    def confirmed():
        voters = authorities()
        if not voters:
            return False
        for voter in voters:
            try:
                response = call(voter, {"store_root_enrollment_status": identity})
            except (requests.ConnectionError, requests.Timeout):
                return False
            if response.status_code in (404, 503):
                return False
            response.raise_for_status()
            assert response.status_code == 200
            assert response.json() == identity
        return time.monotonic() < deadline

    # Only explicit non-application permits a new submission. After
    # transport loss or an unknown outcome, observe the exact identity.
    attempt = 0
    while time.monotonic() < deadline:
        voters = authorities()
        if not voters:
            time.sleep(0.2)
            continue
        voter = voters[attempt % len(voters)]
        attempt += 1
        try:
            response = call(voter, {"store_root_enroll": proof})
        except (requests.ConnectionError, requests.Timeout):
            response = None
        if response is not None:
            outcome = response.headers.get(_ROOT_OUTCOME)
            if response.status_code == 200:
                assert response.json() == identity
            elif _root_retry_proven(response):
                if wait_until(
                    confirmed, timeout_s=max(0, min(2, deadline - time.monotonic()))
                ):
                    return
                continue
            elif response.status_code == 503 and outcome != "unknown-v1":
                # A diagnostic must not contain the signed request, the
                # response body, or an arbitrary value from a header.
                marker = (
                    "absent"
                    if outcome is None
                    else (
                        "not-proposed-v1" if outcome == "not-proposed-v1" else "other"
                    )
                )
                raise AssertionError(
                    f"store-root enrollment HTTP 503 outcome={marker} bytes={len(response.content)}"
                )
            elif response.status_code != 503:
                response.raise_for_status()
                raise AssertionError(
                    f"unexpected store-root enrollment HTTP {response.status_code}"
                )
        assert wait_until(confirmed, timeout_s=max(0, deadline - time.monotonic())), (
            debug_logs()
        )
        return
    raise AssertionError(
        f"store root enrollment {identity['store_id']} did not converge\n{debug_logs()}"
    )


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
        if registered_store_root(snapshot, 2):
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
    proof = local_store_proof(server.binary, server.replica_root, 2, identity)
    enroll_store_root_once(requests, url, proof)


# Use only public, known failure names. Neither a raw response nor a
# free-form outcome header belongs in the test log.
_ROOT_FAILURES = frozenset(
    (
        "MetadataMutationOutcomeUnknown",
        "MetadataMutationNotApplied",
        "MetadataLinearizableReadTimeout",
        "MetadataSnapshotHeadMismatch",
        "MetadataSnapshotUnavailable",
        "MetadataTopologyNotSubmitted",
        "ReadUnavailable",
        "NotLeader",
        "REQUEST_DISPATCH_UNAVAILABLE",
    )
)


def _root_failure(response):
    if response.status_code not in (503, 504):
        return None
    try:
        body = response.json()
    except ValueError:
        body = response.text.strip()
    if isinstance(body, dict):
        # Some routes return a JSON code and others return a JSON error.
        candidates = (body.get("code"), body.get("error"))
    else:
        candidates = (body,)
    return next(
        (tag for tag in candidates if isinstance(tag, str) and tag in _ROOT_FAILURES),
        None,
    )


def enroll_store_root_once(
    client, api_url, proof, *, timeout_s=30.0, resolve_api_url=None
):
    """Retry proven non-application and confirm the exact identity through status."""
    identity = proof["identity"]
    started = time.monotonic()
    deadline = started + timeout_s
    history = {}

    def record(phase, target, result):
        # A final status timeout must not obscure the admission response.
        # Do not include the enrollment proof, credentials or response body.
        if isinstance(result, requests.Response):
            outcome = result.headers.get(_ROOT_OUTCOME)
            label = str(result.status_code)
            if outcome in ("unknown-v1", "not-applied-v1", "not-proposed-v1"):
                label += f"/{outcome}"
            if failure := _root_failure(result):
                label += f"/{failure}"
        else:
            label = type(result).__name__
        elapsed = time.monotonic() - started
        event = f"{phase}@{urlsplit(target).port}={label}"
        first, _, count = history.get(event, (elapsed, elapsed, 0))
        history[event] = (first, elapsed, count + 1)

    def observations():
        # All voters may repeat the same observation for the entire budget.
        return ", ".join(
            f"{first:.2f}s {event}"
            + (f" ({count} times through {last:.2f}s)" if count > 1 else "")
            for event, (first, last, count) in history.items()
        )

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
                allow_redirects=False,
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            record("enroll", target, error)
            response = None
            break
        record("enroll", target, response)
        if (
            response.status_code != 503
            or response.headers.get(_ROOT_OUTCOME) != "not-applied-v1"
        ):
            break
        not_applied = response
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    if response is not None:
        if response.status_code == 200:
            if response.json() != identity:
                raise AssertionError(
                    "store-root enrollment returned a different identity"
                )
            assert time.monotonic() <= deadline, (
                "store-root enrollment response exceeded deadline"
            )
        elif (
            response.status_code != 503
            or _root_failure(response) != "MetadataMutationOutcomeUnknown"
        ):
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
            # A gateway can spend 12 s obtaining a linearizable catalog read.
            # Allow that read to finish without renewing the enrollment budget.
            status = client.post(
                f"{target}/store-roots/enrollment-status",
                json=identity,
                auth=auth,
                timeout=Timeout(total=remaining, connect=5, read=13),
                allow_redirects=False,
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            record("status", target, error)
        else:
            record("status", target, status)
            if status.status_code == 200:
                if status.json() != identity:
                    raise AssertionError(
                        "store-root status returned a different identity"
                    )
                assert time.monotonic() <= deadline, (
                    "store-root enrollment observation exceeded deadline"
                )
                return
            # A conflicting identity or authorization error is permanent.
            assert status.status_code in (404, 503, 504), observations()
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise AssertionError(
        f"store-root enrollment was not confirmed for node={identity.get('node_id')}: "
        + observations()
    )
