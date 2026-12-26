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

"""Qualify native backup publication through independent post-quantum signers."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import select
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import requests
from conftest import AUTH_BOOTSTRAP_PASSWORD, DEFAULT_ANTFLY_BIN, resolve_binary_path
from helpers import wait_until
from port_reservations import LoopbackPortReservations
from test_backup_restore import BACKUP_CONNECTION
from test_managed_enrollment import ManagedEnrollmentCluster, _write_keyring
from test_post_quantum_ingress import _tls_certificate


def _openssl(executable, *args):
    return subprocess.run(
        [executable, *map(str, args)], check=True, capture_output=True, timeout=15
    ).stdout


class StrictEndpoint:
    """One loopback TLS 1.3 exchange with ML-KEM-1024 and ML-DSA-87."""

    def __init__(self, openssl, root, port):
        self.openssl = openssl
        self.root = root
        self.port = port
        root.mkdir(mode=0o700)
        self.ca, self.certificate, _ = _tls_certificate(root, openssl, "ML-DSA-87")

    def start(self, ports):
        ports.ensure_reserved(self.port)
        self.process = ports.handoff_to(
            (self.port,),
            lambda: subprocess.Popen(
                [
                    self.openssl,
                    "s_server",
                    "-quiet",
                    "-naccept",
                    "1",
                    "-accept",
                    f"127.0.0.1:{self.port}",
                    "-cert",
                    str(self.certificate),
                    "-key",
                    str(self.root / "private.pem"),
                    "-tls1_3",
                    "-groups",
                    "SecP384r1MLKEM1024",
                    "-sigalgs",
                    "mldsa87",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            ),
        )

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
        try:
            self.process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate(timeout=5)

    def read_post(self, path):
        data = b""
        fd = self.process.stdout.fileno()
        deadline = time.monotonic() + 30
        while (remaining := deadline - time.monotonic()) > 0:
            readable, _, _ = select.select([fd], [], [], remaining)
            if not readable:
                break
            chunk = os.read(fd, 4096)
            if not chunk:
                break
            data += chunk
            if len(data) > 8192:
                pytest.fail("oversized fixture request")
            if b"\r\n\r\n" not in data:
                continue
            head, body = data.split(b"\r\n\r\n", 1)
            lines = head.split(b"\r\n")
            assert lines[0] == b"POST " + path + b" HTTP/1.1"
            headers = {
                name.strip().lower(): value.strip()
                for name, _, value in (line.partition(b":") for line in lines[1:])
            }
            length = int(headers[b"content-length"])
            if length <= 0 or len(body) > length:
                pytest.fail("invalid fixture request length")
            if len(body) == length:
                return headers, body
        pytest.fail("strict TLS endpoint did not receive a complete POST")

    def refuse_wrap(self):
        headers, body = self.read_post(b"/")
        target = headers[b"x-amz-target"].decode()
        key_id = json.loads(body)["KeyId"]
        self.process.stdin.write(
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\n"
            b"Content-Type: application/x-amz-json-1.1\r\nConnection: close\r\n\r\n{}"
        )
        self.process.stdin.flush()
        return target, key_id


def _generate_signer_key(openssl, private_key, algorithm, key_bytes):
    _openssl(openssl, "genpkey", "-algorithm", algorithm, "-out", private_key)
    der = _openssl(openssl, "pkey", "-in", private_key, "-pubout", "-outform", "DER")
    return der[-key_bytes:].hex()


class ManifestSigner(StrictEndpoint):
    def __init__(self, openssl, root, algorithm, key_bytes, port):
        super().__init__(openssl, root, port)
        self.token = secrets.token_urlsafe(24)
        self.uri = f"https://localhost:{port}/sign"
        self.credential = root / "credential"
        self.credential.touch(mode=0o600)
        self.credential.write_text(self.token + "\n")
        self.private_key = root / "signer.pem"
        self.public_key = _generate_signer_key(
            openssl, self.private_key, algorithm, key_bytes
        )

    def endpoint(self):
        return {
            "uri": self.uri,
            "credential_file": str(self.credential),
            "ca_file": str(self.ca),
        }

    def serve(self):
        payload = self._read_statement()
        statement = self.root / "statement"
        statement.write_bytes(payload)
        signature = _openssl(
            self.openssl,
            "pkeyutl",
            "-sign",
            "-rawin",
            "-inkey",
            self.private_key,
            "-in",
            statement,
            "-pkeyopt",
            "context-string:antfly-backup-manifest-v1",
        )
        self.process.stdin.write(
            f"HTTP/1.1 200 OK\r\nContent-Length: {len(signature)}\r\n".encode()
            + b"Content-Type: application/octet-stream\r\nConnection: close\r\n\r\n"
            + signature
        )
        self.process.stdin.flush()
        return payload

    def _read_statement(self):
        headers, body = self.read_post(b"/sign")
        assert headers[b"content-type"] == b"application/octet-stream"
        assert headers[b"x-antfly-signature-context"] == b"antfly-backup-manifest-v1"
        authorized = headers[b"authorization"] == f"Bearer {self.token}".encode()
        assert authorized, "signer received an invalid credential"
        assert len(body) == 173
        return body


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("coordinator", ["data", "metadata"])
def test_hosted_native_backup_round_trips_with_two_signatures(
    tmp_path, monkeypatch, coordinator, record_property
):
    library = os.environ.get("ANTFLY_PQ_OPENSSL_LIBRARY")
    if not library:
        pytest.skip("set ANTFLY_PQ_OPENSSL_LIBRARY to the OpenSSL 3.5+ libcrypto path")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL", "openssl")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    if coordinator == "metadata":
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test-access-key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
        monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
        monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    with ExitStack() as resources:
        ports = LoopbackPortReservations("127.0.0.1")
        resources.callback(ports.close)
        mldsa_port, slhdsa_port = ports.reserve_many(2)
        mldsa = ManifestSigner(
            openssl, tmp_path / "mldsa", "ML-DSA-87", 2592, mldsa_port
        )
        slhdsa = ManifestSigner(
            openssl, tmp_path / "slhdsa", "SLH-DSA-SHA2-256s", 64, slhdsa_port
        )
        # Generation 42 is stored in path component 2a. Cover both a
        # single-digit policy and a rotated policy with hex letters.
        policy_generation = 42 if coordinator == "metadata" else 1
        generation_path = "2a" if coordinator == "metadata" else "1"
        policy = tmp_path / "policy.json"
        policy.write_text(
            json.dumps(
                {
                    "version": 1,
                    "repository_id": secrets.token_hex(32),
                    "generation": policy_generation,
                    "mldsa_public_key": mldsa.public_key,
                    "slhdsa_public_key": slhdsa.public_key,
                }
            )
        )
        required_policy = tmp_path / "required-writer-policy.json"
        required_policy.write_text(
            json.dumps(
                {
                    **json.loads(policy.read_text()),
                    "version": 2,
                    "write_cipher": "aes256-gcm",
                }
            )
        )
        config = tmp_path / "signers.json"
        config.write_text(
            json.dumps(
                {
                    "version": 1,
                    "policy_file": str(policy),
                    "openssl_library": library,
                    "mldsa": mldsa.endpoint(),
                    "slhdsa": slhdsa.endpoint(),
                }
            )
        )
        monkeypatch.setenv("ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG", str(config))
        monkeypatch.setenv("ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING", "1")
        monkeypatch.setenv(
            "ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY", str(required_policy)
        )
        monkeypatch.setenv("ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY", str(policy))
        monkeypatch.setenv("ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY", library)
        cluster = ManagedEnrollmentCluster(
            binary, root_parent=tmp_path, native_backup=True
        )
        failed = True
        try:
            mldsa.start(ports)
            resources.callback(mldsa.close)
            slhdsa.start(ports)
            resources.callback(slhdsa.close)
            primary_key = secrets.token_hex(16)
            _write_keyring(cluster.primary_keyrings / f"{primary_key}.json")
            table_path = "/databases/default/namespaces/public/tables/signed"
            table = cluster.data_api_urls[0] + table_path
            auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

            def create():
                reply = requests.post(
                    table,
                    auth=auth,
                    json={
                        "storage": {"primary_key_policy_id": primary_key},
                        "num_shards": 1,
                    },
                    timeout=22,
                )
                if reply.status_code == 503:
                    return None
                assert reply.status_code == 201, (reply.text, cluster.debug_logs())
                return reply.json()

            assert wait_until(create, timeout_s=90) is not None, cluster.debug_logs()
            row = requests.post(
                table + "/batch",
                auth=auth,
                json={"inserts": {"row": {"value": 7}}},
                timeout=15,
            )
            assert row.status_code == 201, (row.text, cluster.debug_logs())

            def read(endpoint=table):
                reply = requests.get(endpoint + "/documents/row", auth=auth, timeout=5)
                if reply.status_code in (404, 503):
                    return None
                assert reply.status_code == 200, (reply.text, cluster.debug_logs())
                return reply.json()

            assert wait_until(read, timeout_s=30) == {"value": 7}, cluster.debug_logs()
            repository = cluster.root / "signed-backups"
            repository.mkdir()
            endpoint = table
            if coordinator == "metadata":
                leader = cluster.current_metadata_leader()
                endpoint = cluster.metadata_public_urls[leader - 1] + table_path

            def publish(backup_id):
                return requests.post(
                    endpoint + "/backup",
                    auth=auth,
                    json={
                        "backup_id": backup_id,
                        "location": repository.as_uri(),
                        "connection": BACKUP_CONNECTION,
                    },
                    timeout=50,
                )

            def publish_signed(backup_id):
                with ThreadPoolExecutor(max_workers=1) as callers:
                    request = callers.submit(publish, backup_id)
                    first = mldsa.serve()
                    second = slhdsa.serve()
                    result = request.result(timeout=50)
                assert first == second
                assert result.status_code == 201, (result.text, cluster.debug_logs())
                ref = json.loads((repository / "refs" / backup_id).read_bytes())
                digest = ref["manifest_sha256"]
                manifest = repository / "manifests" / digest
                encoded = manifest.read_bytes()
                assert hashlib.sha256(encoded).hexdigest() == digest
                assert hashlib.sha512(encoded).digest() == first[-64:]
                signatures = (
                    repository / "attestations" / "v1" / generation_path / digest
                )
                reply = subprocess.run(
                    [
                        binary,
                        "backup",
                        "verify-manifest",
                        "--manifest",
                        str(manifest),
                        "--policy",
                        str(policy),
                        "--manifest-sha256",
                        digest,
                        "--openssl-library",
                        library,
                        "--signature-set",
                        str(signatures),
                    ],
                    check=True,
                    capture_output=True,
                    timeout=20,
                )
                assert json.loads(reply.stdout)["backup_id"] == backup_id
                return ref, json.loads(encoded)

            if coordinator == "data":
                # Force a new data leader while retaining the old catalog hint.
                route = wait_until(
                    lambda: cluster.catalog_read(
                        {
                            "native_primary_point_route": {
                                "table": "signed",
                                "key_hex": b"row".hex(),
                            }
                        }
                    ),
                    timeout_s=30,
                )
                assert route is not None, cluster.debug_logs()
                index = int(route["mounted"]["leader_id"]) - 4
                assert 0 <= index < len(cluster.data_procs)
                survivor = (
                    cluster.data_api_urls[(index + 1) % len(cluster.data_procs)]
                    + table_path
                )
                cluster.data_procs[index].kill()
                cluster.data_procs[index].wait(timeout=10)
                try:
                    assert wait_until(lambda: read(survivor), timeout_s=45) == {
                        "value": 7
                    }
                finally:
                    cluster.restart_crashed_node(metadata=False, index=index)
                assert wait_until(read, timeout_s=45) == {"value": 7}

            ref, signed = publish_signed("signed")
            script = (
                Path(__file__).resolve().parents[3]
                / "scripts/verify_retained_backup_keys.py"
            )
            inventory = tmp_path / "retention.json"

            def retained_copy(backup_id, published):
                digest = published["manifest_sha256"]
                signatures = (
                    repository / "attestations" / "v1" / generation_path / digest
                )
                return dict(
                    ref=backup_id,
                    path=str(repository),
                    format="native_repository",
                    sha256=digest,
                    policy=str(policy),
                    signature_set=str(signatures),
                    manifest_trust=dict(
                        repository_id=json.loads(policy.read_text())["repository_id"],
                        generation=policy_generation,
                        mldsa_key_sha256=hashlib.sha256(
                            bytes.fromhex(mldsa.public_key)
                        ).hexdigest(),
                        slhdsa_key_sha256=hashlib.sha256(
                            bytes.fromhex(slhdsa.public_key)
                        ).hexdigest(),
                        signature_set_sha256=hashlib.sha256(
                            signatures.read_bytes()
                        ).hexdigest(),
                    ),
                )

            if coordinator == "data":
                copies = [retained_copy("signed", ref)]
                orphan_keys = tmp_path / "orphan-keys.json"
                _write_keyring(orphan_keys, "orphan-only")
                profiles = tmp_path / "retention-profiles.json"
                profiles.write_text(
                    json.dumps({"orphan": {"keyring": orphan_keys.name}})
                )

                def audit_repository(exit_code):
                    inventory.write_text(json.dumps({"version": 1, "copies": copies}))
                    audit = subprocess.run(
                        [
                            sys.executable,
                            script,
                            inventory,
                            "--antfly",
                            binary,
                            "--manifest-openssl-library",
                            library,
                            "--native-catalog-keyring",
                            cluster.backup_shard_keyring,
                            "--archive-keyring",
                            cluster.backup_shard_keyring,
                            "--keyring-profiles",
                            profiles,
                            "--retiring-key",
                            "orphan-only",
                            "--require-complete-native-repositories",
                        ],
                        capture_output=True,
                        timeout=40,
                    )
                    if audit.returncode != exit_code:
                        pytest.fail(audit.stdout.decode() or audit.stderr.decode())
                    return json.loads(audit.stdout)

                # A valid publication under a different approved verifier
                # or signature set must not qualify the retained generation.
                trust = copies[0]["manifest_trust"]
                for field in (
                    "mldsa_key_sha256",
                    "slhdsa_key_sha256",
                    "signature_set_sha256",
                ):
                    copies[0]["manifest_trust"] = {**trust, field: "ab" * 32}
                    denied = audit_repository(2)["copies"][0]
                    assert denied["status"] == "unverified"
                    assert "wrappers" not in denied
                copies[0]["manifest_trust"] = trust
                complete = audit_repository(0)
                assert complete["copies"][0]["manifest_trust"] == trust
                assert complete["repository_coverage"][0]["status"] == "verified"
                shard = next(
                    entry
                    for entry in signed["objects"]
                    if entry["role"] == "encrypted_shard"
                )
                staged = tmp_path / "orphan.afe"
                subprocess.run(
                    [
                        binary,
                        "backup",
                        "rekey",
                        "--input",
                        repository / "blobs" / "sha256" / shard["content_sha256"],
                        "--out",
                        staged,
                        "--keyring",
                        cluster.backup_shard_keyring,
                        "--new-keyring",
                        orphan_keys,
                    ],
                    check=True,
                    capture_output=True,
                    timeout=25,
                )
                orphan_digest = hashlib.sha256(staged.read_bytes()).hexdigest()
                orphan = repository / "blobs" / "sha256" / orphan_digest
                staged.rename(orphan)
                missing = audit_repository(2)
                assert missing["repository_coverage"][0]["reason"] == (
                    "incomplete_repository_blobs"
                )
                copies.append(
                    dict(
                        ref="orphan",
                        path=str(orphan),
                        format="afe",
                        sha256=orphan_digest,
                        recovery_profile="orphan",
                    )
                )
                accounted = audit_repository(1)
                assert accounted["repository_coverage"][0]["status"] == "verified"
                assert accounted["copies"][1]["status"] == "requires_key"
                orphan.unlink()

            def write_and_confirm(target, value):
                changed = requests.post(
                    target + "/batch",
                    auth=auth,
                    json={"inserts": {"row": {"value": value}}},
                    timeout=15,
                )
                if changed.status_code == 409:
                    # Reconcile an ambiguous commit by reading, never replaying.
                    assert changed.json()["error"] == (
                        "native batch outcome unknown; reconcile before replay"
                    )
                else:
                    assert changed.status_code == 201, (
                        changed.text,
                        cluster.debug_logs(),
                    )
                assert wait_until(
                    lambda: read(target) == {"value": value}, timeout_s=30
                ), cluster.debug_logs()

            cutover_started = None
            if coordinator == "metadata":
                # The two archives must contain different source revisions.
                write_and_confirm(table, 8)

                # Rotate both writer keys together. Only the
                # recovery keyring needs both generations after publication.
                recovery = json.loads(cluster.backup_restore_keyring.read_bytes())
                for ring_path in (
                    cluster.backup_catalog_keyring,
                    cluster.backup_shard_keyring,
                ):
                    ring = json.loads(ring_path.read_bytes())
                    ring["active"] += "-v2"
                    new_wrapper = {"id": ring["active"], "key": secrets.token_hex(32)}
                    ring["keys"].append(new_wrapper)
                    recovery["keys"].append(new_wrapper)
                    ring_path.write_text(json.dumps(ring))
                cluster.backup_restore_keyring.write_text(json.dumps(recovery))

                cutover_started = time.monotonic()
                # An earlier process environment can be restored independently
                # of the deployment-owned publication policy.
                cluster.process_env["ANTFLY_BACKUP_WRITE_CIPHER"] = "unsupported"
                cluster.cold_restart_metadata_voters()
                leader = cluster.current_metadata_leader()
                endpoint = cluster.metadata_public_urls[leader - 1] + table_path
                stale_launch = publish("withdrawn-launch-cipher")
                assert stale_launch.status_code == 503, (
                    stale_launch.text,
                    cluster.debug_logs(),
                )
                assert "encrypted backup unavailable" in stale_launch.text
                assert not (repository / "refs" / "withdrawn-launch-cipher").exists()

                del cluster.process_env["ANTFLY_BACKUP_WRITE_CIPHER"]
                cluster.cold_restart_metadata_voters()
                leader = cluster.current_metadata_leader()
                endpoint = cluster.metadata_public_urls[leader - 1] + table_path
                cluster.cold_restart_data_voters()
                assert wait_until(read, timeout_s=45) == {"value": 8}, (
                    cluster.debug_logs()
                )
                leader = cluster.current_metadata_leader()
                endpoint = cluster.metadata_public_urls[leader - 1] + table_path
                mldsa.close()
                slhdsa.close()
                mldsa.start(ports)
                slhdsa.start(ports)
                aes_ref, upgraded = publish_signed("signed-aes")
                record_property(
                    "key_rotation_to_publication_seconds",
                    round(time.monotonic() - cutover_started, 3),
                )
                keyrings = {
                    "catalog": cluster.backup_catalog_keyring,
                    "encrypted_shard": cluster.backup_shard_keyring,
                }
                assert {entry["role"] for entry in upgraded["objects"]} == set(keyrings)
                for entry in upgraded["objects"]:
                    path = repository / "blobs" / "sha256" / entry["content_sha256"]
                    report = subprocess.run(
                        [
                            binary,
                            "backup",
                            "verify",
                            "--input",
                            path,
                            "--keyring",
                            keyrings[entry["role"]],
                        ],
                        check=True,
                        capture_output=True,
                        timeout=20,
                    )
                    verified = json.loads(report.stdout)
                    assert verified["sha256"] == entry["content_sha256"]
                    assert verified["cipher"] == "aes256-gcm"

                # Keep the predecessor's local wrapping key in the keyring.
                # The selected KMS wrapper must fail closed when it is down.
                catalog = cluster.backup_catalog_keyring
                local_keyring = catalog.read_bytes()
                arn = "arn:aws:kms:us-east-1:123456789012:key/test-cipher-cutover"
                mldsa.close()
                slhdsa.close()
                mldsa.start(ports)
                slhdsa.start(ports)
                (port,) = ports.reserve_many(1)
                kms = StrictEndpoint(openssl, tmp_path / "kms-outage", port)
                kms.start(ports)
                with ExitStack() as outage:
                    outage.callback(kms.close)
                    ring = json.loads(local_keyring)
                    ring["active"] = arn
                    ring["keys"].append(
                        {
                            "id": arn,
                            "aws_kms": {
                                "endpoint": f"https://localhost:{port}/",
                                "ca_file": str(kms.ca),
                                "tls_key_exchange": "require_mlkem1024_mldsa87",
                            },
                        }
                    )
                    try:
                        catalog.write_text(json.dumps(ring))
                        with ThreadPoolExecutor(max_workers=1) as callers:
                            request = callers.submit(publish, "kms-outage")
                            assert kms.refuse_wrap() == ("TrentService.Encrypt", arn)
                            refused = request.result(timeout=50)
                        assert refused.status_code >= 400, refused.text
                        assert not (repository / "refs" / "kms-outage").exists()
                        ready, _, _ = select.select(
                            [mldsa.process.stdout, slhdsa.process.stdout], [], [], 0
                        )
                        assert not ready, (
                            "publication requested signing after wrap failure"
                        )
                    finally:
                        catalog.write_bytes(local_keyring)

            # Neither signer can publish a new ref alone. The retained backup
            # must then restore with both signer processes stopped.
            mldsa.close()
            slhdsa.close()
            slhdsa.start(ports)
            missing_mldsa = publish("missing-mldsa")
            slhdsa.close()
            mldsa.start(ports)
            with ThreadPoolExecutor(max_workers=1) as callers:
                request = callers.submit(publish, "missing-slhdsa")
                mldsa.serve()
                missing_slhdsa = request.result(timeout=50)
            mldsa.close()
            for rejected in (missing_mldsa, missing_slhdsa):
                assert rejected.status_code == 503, (
                    rejected.text,
                    cluster.debug_logs(),
                )
                assert "encrypted backup unavailable" in rejected.text
            assert not (repository / "refs" / "missing-mldsa").exists()
            assert not (repository / "refs" / "missing-slhdsa").exists()
            assert json.loads((repository / "refs" / "signed").read_bytes()) == ref

            destination_name = "/databases/default/namespaces/public/tables/restored"
            destination_key = secrets.token_hex(16)
            _write_keyring(cluster.primary_keyrings / f"{destination_key}.json")

            def metadata_url():
                leader = cluster.metadata_leader_id_once(request_timeout_s=2)
                return (
                    None if leader is None else cluster.metadata_public_urls[leader - 1]
                )

            last_restore_response = None

            def request_restore(backup_id, name, key):
                nonlocal last_restore_response
                owner = metadata_url()
                if owner is None:
                    return None
                response = requests.post(
                    owner + name + "/restore",
                    auth=auth,
                    json={
                        "backup_id": backup_id,
                        "location": repository.as_uri(),
                        "connection": BACKUP_CONNECTION,
                        "destination_primary_key_policy_id": key,
                    },
                    headers={"Idempotency-Key": f"restore-{backup_id}-{key}"},
                    timeout=18,
                )
                last_restore_response = (response.status_code, response.text)
                if response.status_code == 503:
                    return None
                return response.status_code, response.json()

            def recover(backup_id, name, key, expected=7):
                admitted = wait_until(
                    lambda: request_restore(backup_id, name, key), timeout_s=65
                )
                assert admitted is not None, (
                    last_restore_response,
                    cluster.debug_logs(),
                )
                status, job = admitted
                assert status == 202, (job, cluster.debug_logs())
                last_restore = job

                def observe_restore():
                    nonlocal last_restore
                    owner = metadata_url()
                    if owner is None:
                        return None
                    response = requests.get(
                        owner + f"/restore/jobs/{job['job_id']}", auth=auth, timeout=8
                    )
                    if response.status_code in (404, 503):
                        return None
                    response.raise_for_status()
                    state = response.json()
                    last_restore = state
                    assert state["phase"] not in ("failed", "cancelled"), (
                        state,
                        cluster.debug_logs(),
                    )
                    return state if state["phase"] == "succeeded" else None

                restored = wait_until(observe_restore, timeout_s=100)
                assert restored is not None, (last_restore, cluster.debug_logs())
                assert restored["result"] == {
                    "restore": "committed",
                    "durability": "durable",
                }
                # The cold drill owns the first read after admission checks.
                if expected is not None:
                    destination = cluster.data_api_urls[0] + name
                    assert wait_until(lambda: read(destination), timeout_s=30) == {
                        "value": expected
                    }, cluster.debug_logs()
                assert restored["job_id"] == job["job_id"]
                return restored

            if cutover_started is not None:
                aes_key = secrets.token_hex(16)
                _write_keyring(cluster.primary_keyrings / f"{aes_key}.json")
                restore_started = time.monotonic()
                recover("signed-aes", destination_name + "-aes", aes_key, expected=8)
                verified = time.monotonic()
                record_property(
                    "key_rotation_to_verified_restore_seconds",
                    round(verified - cutover_started, 3),
                )
                record_property(
                    "aes_restore_to_verified_read_seconds",
                    round(verified - restore_started, 3),
                )

            signature_set = (
                repository
                / "attestations"
                / "v1"
                / generation_path
                / ref["manifest_sha256"]
            )
            original_signatures = signature_set.read_bytes()
            magic = b"AFMS\x01"
            assert original_signatures.startswith(magic)
            assert len(original_signatures) == len(magic) + 4627 + 29792
            # Change one signature at a time without changing the length or
            # header so each request reaches cryptographic verification.
            try:
                for algorithm, offset in (
                    ("ML-DSA-87", len(magic)),
                    ("SLH-DSA-SHA2-256s", len(original_signatures) - 1),
                ):
                    damaged = bytearray(original_signatures)
                    damaged[offset] ^= 1
                    signature_set.write_bytes(damaged)
                    rejected = wait_until(
                        lambda: request_restore(
                            "signed", destination_name, destination_key
                        ),
                        timeout_s=65,
                    )
                    assert rejected is not None, (
                        algorithm,
                        last_restore_response,
                        cluster.debug_logs(),
                    )
                    status, body = rejected
                    assert status == 400, (algorithm, body)
                    assert body["error"] == "backup generation failed verification"
                    assert "job_id" not in body
            finally:
                signature_set.write_bytes(original_signatures)

            # The same destination and idempotency key remain available after
            # both rejections. Cold recovery still needs neither live signer.
            recover("signed", destination_name, destination_key)
            destination = cluster.data_api_urls[0] + destination_name

            def restart_coordinator():
                nonlocal endpoint
                if coordinator == "metadata":
                    cluster.cold_restart_metadata_voters()
                    leader = cluster.current_metadata_leader()
                    endpoint = cluster.metadata_public_urls[leader - 1] + table_path
                else:
                    cluster.data_procs[0].kill()
                    cluster.data_procs[0].wait(timeout=10)
                    cluster.restart_crashed_node(metadata=False, index=0)
                assert wait_until(read, timeout_s=30) == {
                    "value": 8 if coordinator == "metadata" else 7
                }, cluster.debug_logs()

            # Lose the signer configuration while retaining the trusted
            # launch requirement. Reads and completed backups remain usable.
            del cluster.process_env["ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG"]
            if coordinator == "metadata":
                cluster.configure_manifest_verifier(None, None)
            restart_coordinator()
            if coordinator == "metadata":
                denied_destination = destination_name + "-without-verifier"
                denied_dest_key = secrets.token_hex(16)
                _write_keyring(cluster.primary_keyrings / f"{denied_dest_key}.json")
                last_denial = None

                def admit_without_verifier():
                    nonlocal last_denial
                    owner = metadata_url()
                    if owner is None:
                        return None
                    response = requests.post(
                        owner + denied_destination + "/restore",
                        auth=auth,
                        json={
                            "backup_id": "signed",
                            "location": repository.as_uri(),
                            "connection": BACKUP_CONNECTION,
                            "destination_primary_key_policy_id": denied_dest_key,
                        },
                        headers={"Idempotency-Key": "restore-without-verifier"},
                        timeout=18,
                    )
                    last_denial = response.text[:200]
                    assert response.status_code == 503, (
                        response.text,
                        cluster.debug_logs(),
                    )
                    if (
                        "native restores require a configured backup manifest verifier"
                        in response.text
                    ):
                        return response.json()
                    return None

                refusal = wait_until(admit_without_verifier, timeout_s=45)
                assert refusal is not None, (last_denial, cluster.debug_logs())
                assert "job_id" not in refusal
                assert wait_until(lambda: read(destination), timeout_s=30) == {
                    "value": 7
                }
            denied = publish("missing-signer-config")
            assert denied.status_code == 503, (denied.text, cluster.debug_logs())
            assert (
                "encrypted backup requires configured manifest signers" in denied.text
            )
            assert not (repository / "refs" / "missing-signer-config").exists()

            newer = json.loads(required_policy.read_text())
            newer["generation"] += 1
            required_policy.write_text(json.dumps(newer))
            cluster.process_env["ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG"] = str(
                config
            )
            del cluster.process_env["ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING"]
            restart_coordinator()
            denied = publish("stale-signer-config")
            assert denied.status_code == 503, (denied.text, cluster.debug_logs())
            assert (
                "encrypted backup signer policy does not match the required policy"
                in denied.text
            )
            assert not (repository / "refs" / "stale-signer-config").exists()

            if coordinator == "metadata":
                # The publication policy change must leave the source writable.
                write_and_confirm(table, 10)
                # The new publication floor must not silently replace the
                # independently pinned verifier for a retained generation.
                historical = destination_name + "-historical"
                historical_key = secrets.token_hex(16)
                _write_keyring(cluster.primary_keyrings / f"{historical_key}.json")
                trusted = json.loads(policy.read_text())
                # Use valid independent keys. Each single-field substitution
                # must fail even when the generation and other signer match.
                substitutions = {
                    "generation": newer["generation"],
                    "repository_id": secrets.token_hex(32),
                    "mldsa_public_key": _generate_signer_key(
                        openssl, tmp_path / "other-ml.pem", "ML-DSA-87", 2592
                    ),
                    "slhdsa_public_key": _generate_signer_key(
                        openssl, tmp_path / "other-slh.pem", "SLH-DSA-SHA2-256s", 64
                    ),
                }
                for field, value in substitutions.items():
                    assert trusted[field] != value
                    current_policy = tmp_path / f"wrong-{field}.json"
                    current_policy.write_text(json.dumps({**trusted, field: value}))
                    cluster.configure_manifest_verifier(current_policy, library)
                    cluster.cold_restart_metadata_voters()
                    leases = set((repository / "leases").glob("restore-*"))
                    refused = wait_until(
                        lambda: request_restore("signed", historical, historical_key),
                        timeout_s=65,
                    )
                    assert refused is not None, (
                        field,
                        last_restore_response,
                        cluster.debug_logs(),
                    )
                    status, body = refused
                    assert status == 400, (field, body)
                    assert body["error"] == "backup generation failed verification", (
                        field
                    )
                    assert "job_id" not in body, field
                    assert set((repository / "leases").glob("restore-*")) == leases, (
                        field
                    )
                cluster.configure_manifest_verifier(policy, library)
                cluster.cold_restart_metadata_voters()
                recover("signed", historical, historical_key)

                # Prove the committed tables survive loss of repository access
                # and process-local state, including both key generations.
                detached = repository.with_name("detached-backups")
                repository.rename(detached)
                try:
                    restart_started = time.monotonic()
                    cluster.cold_restart_metadata_voters()
                    cluster.cold_restart_data_voters()
                    assert wait_until(lambda: read() == {"value": 10}, timeout_s=45)
                    for name, expected in (
                        (historical, 7),
                        (destination_name, 7),
                        (destination_name + "-aes", 8),
                    ):
                        for api in cluster.data_api_urls:
                            assert wait_until(
                                lambda url=api + name: read(url), timeout_s=45
                            ) == {"value": expected}, cluster.debug_logs()
                    record_property(
                        "detached_restart_to_verified_reads_seconds",
                        round(time.monotonic() - restart_started, 3),
                    )
                    # The restored primary must be independently writable.
                    recovered = cluster.data_api_urls[0] + historical
                    write_and_confirm(recovered, 9)
                    cluster.cold_restart_data_voters()
                    assert wait_until(
                        lambda: read(recovered) == {"value": 9}, timeout_s=45
                    )
                    assert wait_until(lambda: read() == {"value": 10}, timeout_s=45)
                    assert wait_until(
                        lambda: read(destination) == {"value": 7}, timeout_s=45
                    )
                finally:
                    detached.rename(repository)

            generations = {"signed": (ref, signed, 7)}
            if coordinator == "metadata":
                generations["signed-aes"] = (aes_ref, upgraded, 8)
                catalog_ring = cluster.backup_catalog_keyring
                recovery_ring = cluster.backup_restore_keyring
            else:
                catalog_ring = recovery_ring = cluster.backup_shard_keyring

            def pin_repository():
                inventory.write_text(
                    json.dumps(
                        {
                            "version": 1,
                            "copies": [
                                retained_copy(name, publication)
                                for name, (publication, _, _) in generations.items()
                            ],
                        }
                    )
                )

            def stage_generations(destination, names, *, interrupt=False):
                command = [
                    sys.executable,
                    script.with_name("stage_native_recovery.py"),
                    inventory,
                    "--inventory-sha256",
                    hashlib.sha256(inventory.read_bytes()).hexdigest(),
                    *(arg for name in names for arg in ("--ref", name)),
                    "--destination",
                    destination,
                    *recovery_options,
                ]
                if interrupt:
                    # Pause one byte short of the final distinct object. Then
                    # stop after copying that byte without running cleanup.
                    objects = {
                        obj["content_sha256"]: obj["logical_size_bytes"]
                        for name in names
                        for obj in generations[name][1]["objects"]
                    }
                    budget = sum(objects.values()) - 1
                    pending = subprocess.run(
                        [*command, "--max-copy-bytes", str(budget)],
                        capture_output=True,
                        timeout=45,
                    )
                    assert pending.returncode == 3, pending.stderr
                    progress = json.loads(pending.stdout)
                    assert progress["status"] == "pending"
                    assert progress["copied_blob_bytes"] == budget
                    assert not (destination / "refs").exists()
                    command.append("--resume")
                    stopped = subprocess.run(
                        [
                            sys.executable,
                            "-c",
                            "import os, sys; "
                            "sys.path.insert(0, os.path.dirname(sys.argv.pop(1))); "
                            "import stage_native_recovery as staging; "
                            "staging.verify_native_repository = lambda *args: os._exit(73); "
                            "sys.exit(staging.main())",
                            *command[1:],
                        ],
                        capture_output=True,
                        timeout=45,
                    )
                    assert stopped.returncode == 73, stopped.stderr
                    assert not (destination / "refs").exists()
                    copied = next((destination / "blobs/sha256").iterdir())
                    before = copied.stat()
                staged = subprocess.run(command, capture_output=True, timeout=45)
                if interrupt:
                    assert copied.stat().st_ino == before.st_ino
                    assert copied.stat().st_mtime_ns == before.st_mtime_ns
                assert staged.returncode == 0, staged.stderr
                result = json.loads(staged.stdout)
                assert result["status"] == "staged"
                rows = result["generations"] if len(names) > 1 else [result]
                assert [row["ref"] for row in rows] == list(names)
                for row in rows:
                    publication, selected, _ = generations[row["ref"]]
                    assert row["manifest_sha256"] == publication["manifest_sha256"]
                    assert row["verified_object_count"] == len(selected["objects"])
                if interrupt:
                    return staged.stdout
                # A lost CLI reply after publication must be recoverable
                # without another transfer. Feed the rechecked receipt to
                # both cold restore and provider reconciliation.
                rechecked = subprocess.run(
                    [*command, "--verify-published"],
                    capture_output=True,
                    timeout=45,
                )
                assert rechecked.returncode == 0, rechecked.stderr
                assert rechecked.stdout == staged.stdout
                # Remove every donor path, including refs, attestations and
                # seals. The approved digest is held outside both repositories.
                receipt_pin = hashlib.sha256(staged.stdout).hexdigest()
                offline = repository.with_name("offline-retained")
                repository.rename(offline)
                try:
                    detached = subprocess.run(
                        [
                            *command,
                            "--verify-published",
                            "--published-receipt-sha256",
                            receipt_pin,
                        ],
                        capture_output=True,
                        timeout=45,
                        check=True,
                    )
                finally:
                    offline.rename(repository)
                assert detached.stdout == staged.stdout
                return detached.stdout

            recovery_options = [
                "--antfly",
                binary,
                "--manifest-openssl-library",
                library,
                "--native-catalog-keyring",
                catalog_ring,
                "--archive-keyring",
                cluster.backup_shard_keyring,
            ]
            # Keep every successfully published generation in a single
            # independent repository and audit all distinct retained bytes.
            pin_repository()
            retained = tmp_path / "retained"
            stage_generations(retained, generations, interrupt=True)
            repository = retained
            pin_repository()
            audit = subprocess.run(
                [
                    sys.executable,
                    script,
                    inventory,
                    *recovery_options,
                    "--retiring-key",
                    "shards",
                    "--require-complete-native-repositories",
                    "--require-key-descriptors",
                ],
                capture_output=True,
                timeout=45,
            )
            assert audit.returncode == 1, (audit.stdout, audit.stderr)
            audit_file = tmp_path / "retention-audit.json"
            audit_file.write_bytes(audit.stdout)
            audited = json.loads(audit.stdout)
            assert audited["status"] == "retirement_dependency"
            audited_copies = {row["ref"]: row for row in audited["copies"]}
            assert audited_copies["signed"]["status"] == "requires_key"
            if coordinator == "metadata":
                assert audited_copies["signed-aes"]["status"] == "verified_other_key"
                for name, suffix in (("signed", ""), ("signed-aes", "-v2")):
                    assert {
                        w["wrapping_key_id"] for w in audited_copies[name]["wrappers"]
                    } == {"catalog" + suffix, "shards" + suffix}
            assert audited["repository_coverage"] == [
                {
                    "path": str(retained),
                    "status": "verified",
                    "manifest_count": len(generations),
                    "blob_count": len(
                        {
                            blob["content_sha256"]
                            for _, manifest, _ in generations.values()
                            for blob in manifest["blobs"]
                        }
                    ),
                }
            ]
            staged_copies = {}
            generation_pins = {}
            # Pin the exact same atomic publication for every cold restore
            # and provider comparison, including after key rotation.
            publication_root = tmp_path / "published"
            stage_bytes = stage_generations(publication_root, generations)
            stage_batch = json.loads(stage_bytes)
            for staged_report in stage_batch.get("generations", [stage_batch]):
                name = staged_report["ref"]
                scratch = tmp_path / f"restore-{name}"
                scratch.mkdir(mode=0o700)
                digest = staged_report["manifest_sha256"]
                members = [
                    "refs/" + name,
                    "seals/" + digest,
                    "manifests/" + digest,
                    f"attestations/v1/{generation_path}/{digest}",
                    *(
                        "blobs/sha256/" + w["content_sha256"]
                        for w in audited_copies[name]["wrappers"]
                    ),
                ]
                for member in members:
                    target = scratch / member
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(publication_root / member, target)
                # Recompute the commitment from the physical staged files,
                # independently of signature verification and staging code.
                commitment = hashlib.sha256(
                    b"antfly/native-repository/generation/v1\x00"
                )
                files = sorted(path for path in scratch.rglob("*") if path.is_file())
                assert len(files) == staged_report["verified_object_count"] + 4
                for path in files:
                    with path.open("rb") as stream:
                        digest = hashlib.file_digest(stream, "sha256").hexdigest()
                    value = [
                        path.relative_to(scratch).as_posix(),
                        path.stat().st_size,
                        digest,
                    ]
                    commitment.update(
                        json.dumps(value, separators=(",", ":")).encode("ascii") + b"\n"
                    )
                assert commitment.hexdigest() == staged_report["generation_sha256"]
                generation_pins[name] = commitment.hexdigest()
                # Prove the recovery target needs only the keys reported for
                # this generation, even while the fleet retains both.
                required = {
                    w["wrapping_key_id"] for w in audited_copies[name]["wrappers"]
                }
                keys = [
                    key
                    for key in json.loads(recovery_ring.read_bytes())["keys"]
                    if key["id"] in required
                ]
                assert {key["id"] for key in keys} == required
                archive_keys = tmp_path / f"recovery-{name}.json"
                archive_keys.touch(mode=0o600)
                archive_keys.write_text(
                    json.dumps({"active": keys[0]["id"], "keys": keys})
                )
                # Opening the repository for restore creates local coordinator
                # and epoch files. Preserve the exact published generation first.
                shutil.copytree(scratch, tmp_path / f"published-{name}")
                staged_copies[name] = scratch, staged_report, archive_keys
            failed = False
        finally:
            cluster.stop(test_failed=failed)

        # Start a new catalog with independently generated store roots.
        class RecoveryCluster(ManagedEnrollmentCluster):
            def _write_config(self):
                super()._write_config()
                shutil.copyfile(archive_keys, self.backup_restore_keyring)

        monkeypatch.delenv("ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG")
        probes = {}
        for backup_id, (
            repository,
            staged_report,
            archive_keys,
        ) in staged_copies.items():
            digest = staged_report["manifest_sha256"]
            expected_value = generations[backup_id][2]
            cluster = RecoveryCluster(binary, root_parent=tmp_path, native_backup=True)
            failed = True
            try:
                assert not (cluster.primary_keyrings / f"{primary_key}.json").exists()
                new_key = secrets.token_hex(16)
                _write_keyring(cluster.primary_keyrings / f"{new_key}.json")
                seal = repository / "seals" / digest
                offline_seal = tmp_path / "missing-seal"
                seal.rename(offline_seal)
                try:
                    missing = wait_until(
                        lambda: request_restore(backup_id, destination_name, new_key),
                        timeout_s=45,
                    )
                    assert missing is not None, (
                        last_restore_response,
                        cluster.debug_logs(),
                    )
                    status, body = missing
                    assert status == 404, body
                    assert body["error"] == "published backup generation not found"
                    assert "job_id" not in body
                finally:
                    offline_seal.rename(seal)
                monkeypatch.syspath_prepend(str(script.parent))
                from recovery.drills import document_digest
                from recovery.native import drill

                target = cluster.data_api_urls[0] + destination_name

                def voters():
                    return {
                        f"{role}-{i}": str(proc.pid)
                        for role, group in (
                            ("metadata", cluster.metadata_procs),
                            ("data", cluster.data_procs),
                        )
                        for i, proc in enumerate(group)
                        if proc.poll() is None
                    }

                def lookup(key):
                    def get():
                        response = requests.get(
                            target + "/documents/" + key, auth=auth, timeout=5
                        )
                        if response.status_code in (404, 503):
                            return None
                        response.raise_for_status()
                        return response.json(), int(
                            response.headers["X-Antfly-Version"]
                        )

                    return wait_until(get, timeout_s=45)

                def restart():
                    cluster.cold_restart_metadata_voters()
                    cluster.cold_restart_data_voters()

                def detach_and_restart():
                    repository.rename(tmp_path / f"offline-{backup_id}")
                    _write_keyring(cluster.backup_restore_keyring, "unrelated")
                    restart()

                def write_successor(key):
                    assert key == "row"
                    write_and_confirm(target, 11)

                roster = [
                    f"{role}-{i}"
                    for role, group in (
                        ("metadata", cluster.metadata_procs),
                        ("data", cluster.data_procs),
                    )
                    for i in range(len(group))
                ]
                expected_probe = {
                    "generation_sha256": generation_pins[backup_id],
                    "table_name": "restored",
                    "destination_primary_key_policy_id": new_key,
                    "idempotency_key": f"restore-{backup_id}-{new_key}",
                    "manifest_policy_generation": policy_generation,
                    "voters": roster,
                    "document_key": "row",
                    "document_sha256": document_digest({"value": expected_value}),
                    "successor_document_sha256": document_digest({"value": 11}),
                }
                evidence = drill(
                    identity="disposable",
                    scope_id="local",
                    staged=stage_batch,
                    restore=lambda: recover(
                        backup_id, destination_name, new_key, expected=None
                    ),
                    voters=voters,
                    read=lookup,
                    expected=expected_probe,
                    inventory_sha256=audited["inventory_sha256"],
                    copy=next(
                        c
                        for c in json.loads(inventory.read_bytes())["copies"]
                        if c["ref"] == backup_id
                    ),
                    detach_and_restart=detach_and_restart,
                    write_successor=write_successor,
                    restart=restart,
                )
                report = tmp_path / f"native-{backup_id}.json"
                report.write_text(json.dumps(evidence))
                probes[backup_id] = {
                    **expected_probe,
                    "report": report.name,
                    "report_sha256": hashlib.sha256(report.read_bytes()).hexdigest(),
                }
                failed = False
            finally:
                cluster.stop(test_failed=failed)

        pin = audited["inventory_sha256"]
        plan = tmp_path / "plan.json"
        plan.write_text(
            json.dumps(
                {
                    "version": 1,
                    "recovery_identity": "disposable",
                    "scopes": {
                        "local": {
                            "inventory": inventory.name,
                            "inventory_sha256": pin,
                            "probes": probes,
                        }
                    },
                }
            )
        )
        receipt = subprocess.run(
            [
                sys.executable,
                script.with_name("verify_local_backup_recovery.py"),
                plan,
                "--antfly",
                binary,
                "--scratch-dir",
                tmp_path,
            ],
            timeout=15,
            capture_output=True,
        )
        assert receipt.returncode == 0, (receipt.stderr, probes)
        receipt_file = tmp_path / "backup-receipt.json"
        receipt_file.write_bytes(receipt.stdout)
        fleet_plan = tmp_path / "retirement-plan.json"
        fleet_plan.write_text(
            json.dumps(
                {
                    "version": 3,
                    "not_before": audited["started_at"],
                    "valid_until": (datetime.now(UTC) + timedelta(minutes=5)).strftime(
                        "%Y-%m-%dT%H:%M:%SZ"
                    ),
                    "fleet_retiring_keys": ["shards"],
                    "scopes": [
                        {
                            "id": "local",
                            "audit": "retained-backup-keys",
                            "scope": {
                                "repository_roots": [str(retained)],
                                "directory_envelope_roots": [],
                            },
                            "inventory": inventory.name,
                            "inventory_sha256": pin,
                            "report": audit_file.name,
                            "report_sha256": hashlib.sha256(audit.stdout).hexdigest(),
                            "key_dependency_version": 1,
                            "retiring_keys": ["shards"],
                            "retiring_archive_ciphers": [],
                        }
                    ],
                    "backup_recovery": {
                        "path": receipt_file.name,
                        "recovery_identity": "disposable",
                        "sha256": hashlib.sha256(receipt.stdout).hexdigest(),
                        "report_version": 2,
                        "native_probes": {"local": probes},
                    },
                }
            )
        )
        decision = subprocess.run(
            [
                sys.executable,
                script.with_name("verify_key_retirement_evidence.py"),
                fleet_plan,
                "--dependency-manifest",
            ],
            capture_output=True,
            timeout=15,
        )
        assert decision.returncode == 1, (decision.stdout, decision.stderr)
        verdict = json.loads(decision.stdout)
        assert verdict["status"] == "retirement_dependency"
        assert verdict["fleet"]["backup_recovery"]["copy_count"] == len(generations)
        (key,) = verdict["fleet"]["keys"]
        assert key["dependencies"] == [
            {"scope_id": "local", "ref": "signed", "format": "native_repository"}
        ]
        (scope,) = verdict["dependency_manifest"]["scopes"]
        links = {
            row["resource"]["ref"]: row["backup_recovery"]["native_restore"]
            for row in scope["resources"]
        }
        assert links.keys() == probes.keys()
        for name, link in links.items():
            assert link["report_sha256"] == probes[name]["report_sha256"]
            assert link["generation_sha256"] == generation_pins[name]
            assert link["successor_write_verified"] is True
            assert (
                link["destination_primary_key_policy_id"]
                == probes[name]["destination_primary_key_policy_id"]
            )

        # The local recovery receipt stays separate from the simulated provider
        # audit. Compare both retained generations, including the rotated keys.
        from test_verify_gcs_native_copies import verify_signed_publication

        for name, (_, staged, _) in staged_copies.items():
            verify_signed_publication(
                fleet_plan, tmp_path / f"published-{name}", staged, stage_bytes
            )
