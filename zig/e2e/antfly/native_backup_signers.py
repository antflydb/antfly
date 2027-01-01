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

"""Local signing services and separate verification policy for native backups."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import select
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import pytest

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

    def read_post(self, path, publication):
        """Wait for exactly one request while its publisher is still running."""

        def require_pending():
            if not publication.done():
                return
            # Preserve the original admission error or transport exception.
            # A successful early return is also invalid. Never treat a
            # missing signing or wrapping request as a completed exchange.
            result = publication.result()
            status = getattr(result, "status_code", None)
            detail = f" (HTTP {status})" if type(status) is int else ""
            pytest.fail(f"publication finished before the strict TLS POST{detail}")

        data = b""
        fd = self.process.stdout.fileno()
        deadline = time.monotonic() + 30
        while (remaining := deadline - time.monotonic()) > 0:
            require_pending()
            readable, _, _ = select.select([fd], [], [], min(remaining, 0.25))
            if not readable:
                continue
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
                require_pending()
                return headers, body
        require_pending()
        pytest.fail("strict TLS endpoint did not receive a complete POST")

    def refuse_wrap(self, publication):
        headers, body = self.read_post(b"/", publication)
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

    def serve(self, publication):
        payload = self._read_statement(publication)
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

    def _read_statement(self, publication):
        headers, body = self.read_post(b"/sign", publication)
        assert headers[b"content-type"] == b"application/octet-stream"
        assert headers[b"x-antfly-signature-context"] == b"antfly-backup-manifest-v1"
        authorized = headers[b"authorization"] == f"Bearer {self.token}".encode()
        assert authorized, "signer received an invalid credential"
        assert len(body) == 173
        return body


class ManifestAuthority:
    """Two independent one-request signers for one repository generation."""

    def __init__(self, root, ports, *, generation=1, repository_id=None):
        self.root = root
        self.library = os.environ["ANTFLY_PQ_OPENSSL_LIBRARY"]
        assert Path(self.library).is_absolute() and Path(self.library).is_file()
        self.openssl = os.environ.get("ANTFLY_PQ_OPENSSL", "openssl")
        self.ports = ports
        root.mkdir(mode=0o700)
        mldsa_port, slhdsa_port = ports.reserve_many(2)
        self.mldsa = ManifestSigner(
            self.openssl, root / "mldsa", "ML-DSA-87", 2592, mldsa_port
        )
        self.slhdsa = ManifestSigner(
            self.openssl, root / "slhdsa", "SLH-DSA-SHA2-256s", 64, slhdsa_port
        )
        self.generation = generation
        self.repository_id = repository_id or secrets.token_hex(32)
        policy = dict(
            version=1,
            repository_id=self.repository_id,
            generation=generation,
            mldsa_public_key=self.mldsa.public_key,
            slhdsa_public_key=self.slhdsa.public_key,
        )
        # Provision trust from the fixture independently of the repository
        # and writer. A verifier needs no signer credentials or private keys.
        self.policy = root / "verifier.json"
        self.policy.write_text(json.dumps(policy))
        writer = root / "writer.json"
        writer.write_text(json.dumps(policy))
        self.config = root / "signers.json"
        self.config.write_text(
            json.dumps(
                dict(
                    version=1,
                    policy_file=str(writer),
                    openssl_library=self.library,
                    mldsa=self.mldsa.endpoint(),
                    slhdsa=self.slhdsa.endpoint(),
                )
            )
        )

    def publish(self, binary, repository, backup_id, submit):
        """Require both signatures on the exact manifest before reading its ref."""
        with ExitStack() as services:
            for signer in (self.mldsa, self.slhdsa):
                signer.start(self.ports)
                services.callback(signer.close)
            with ThreadPoolExecutor(max_workers=1) as callers:
                request = callers.submit(submit, backup_id)
                first = self.mldsa.serve(request)
                # The ref must stay private until the second signer responds.
                assert not (repository / "refs" / backup_id).exists()
                second = self.slhdsa.serve(request)
                request.result(timeout=50)
        assert first == second
        ref = json.loads((repository / "refs" / backup_id).read_bytes())
        digest = ref["manifest_sha256"]
        manifest = repository / "manifests" / digest
        encoded = manifest.read_bytes()
        assert hashlib.sha256(encoded).hexdigest() == digest
        assert hashlib.sha512(encoded).digest() == first[-64:]
        signatures = (
            repository / "attestations" / "v1" / f"{self.generation:x}" / digest
        )
        reply = subprocess.run(
            [
                binary,
                "backup",
                "verify-manifest",
                "--manifest",
                str(manifest),
                "--policy",
                str(self.policy),
                "--manifest-sha256",
                digest,
                "--openssl-library",
                self.library,
                "--signature-set",
                str(signatures),
            ],
            check=True,
            capture_output=True,
            timeout=20,
        )
        assert json.loads(reply.stdout)["backup_id"] == backup_id
        return ref, json.loads(encoded)


def record_verified_native_restore(record_property):
    record_property("native_manifest_signatures", "ML-DSA-87+SLH-DSA-SHA2-256s")
    record_property("native_manifest_verifier", "independent")
