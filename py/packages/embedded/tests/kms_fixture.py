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

"""Loopback KMS transport for SDK and packaged server recovery tests."""

import base64
import hashlib
import hmac
import json
import os
import secrets
import ssl
import subprocess
import threading
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import pytest

REGION = "us-east-1"
ARN_PREFIX = f"arn:aws:kms:{REGION}:123456789012:key/"
WRITER = ARN_PREFIX + "10000000-aaaa-bbbb-cccc-000000000001"
BACKUP = ARN_PREFIX + "20000000-aaaa-bbbb-cccc-000000000002"
RECOVERY = ARN_PREFIX + "30000000-aaaa-bbbb-cccc-000000000003"


def verify_signature(headers, body, credentials):
    auth = headers["Authorization"].removeprefix("AWS4-HMAC-SHA256 ")
    parts = dict(field.split("=", 1) for field in auth.split(", "))
    access, date, region, service, terminal = parts["Credential"].split("/")
    assert (region, service, terminal) == (REGION, "kms", "aws4_request")
    secret, token = credentials[access]
    assert headers["X-Amz-Security-Token"] == token
    digest = hashlib.sha256(body).hexdigest()
    assert headers.get("X-Amz-Content-Sha256", digest) == digest
    signed = parts["SignedHeaders"]
    required_headers = {
        "content-type",
        "host",
        "x-amz-date",
        "x-amz-security-token",
        "x-amz-target",
    }
    if "X-Amz-Content-Sha256" in headers:
        required_headers.add("x-amz-content-sha256")
    assert required_headers.issubset(signed.split(";"))
    assert headers["Content-Type"] == "application/x-amz-json-1.1"
    block = "".join(f"{name}:{headers[name]}\n" for name in signed.split(";"))
    request = f"POST\n/\n\n{block}\n{signed}\n{digest}".encode()
    scope = "/".join((date, region, service, terminal))
    to_sign = f"AWS4-HMAC-SHA256\n{headers['X-Amz-Date']}\n{scope}\n{hashlib.sha256(request).hexdigest()}".encode()
    derived = ("AWS4" + secret).encode()
    for step in (date, region, service, terminal):
        derived = hmac.digest(derived, step.encode(), "sha256")
    assert hmac.compare_digest(hmac.new(derived, to_sign, "sha256").hexdigest(), parts["Signature"])
    return access


def _kms_tls_identity(stack: ExitStack, tmp_path: Path) -> tuple[str, Path, Path, Path]:
    proxy = os.environ.get("ANTFLY_KMS_TEST_TLS_PROXY")
    if not proxy:
        pytest.skip("set ANTFLY_KMS_TEST_TLS_PROXY to the Go TLS fixture")
    cert, key, ca = (os.environ.get(f"ANTFLY_KMS_TEST_TLS_{name}") for name in ("CERT", "KEY", "CA"))
    if cert or key or ca:
        if not (cert and key and ca):
            pytest.fail("supply all three KMS TLS certificate, key and CA paths together")
        return proxy, Path(cert), Path(key), Path(ca)
    parent = stack.enter_context(TemporaryDirectory(dir=tmp_path))
    identity = Path(parent) / "localhost"
    subprocess.run([proxy, "--generate-test-identity", identity], check=True, timeout=30)
    return proxy, identity / "cert.pem", identity / "key.pem", identity / "ca.pem"


def _start_kms_tls_proxy(stack, tmp_path, upstream, identity, *, mode="hybrid"):
    proxy, cert, key, ca = identity
    args = {"hybrid": [], "classical": ["--classical"], "mlkem768": ["--mlkem768"], "classical-auth": []}
    if mode == "classical-auth":
        # Only the disposable test CA issues both leaf types.
        assert not os.environ.get("ANTFLY_KMS_TEST_TLS_CERT")
        cert = cert.with_name("classical-cert.pem")
        key = key.with_name("classical-key.pem")
    log = tmp_path / f"{mode}-tls.log"
    stream = stack.enter_context(log.open("w"))
    process = subprocess.Popen(
        [
            proxy,
            "--upstream",
            upstream,
            "--cert",
            str(cert),
            "--key",
            str(key),
            *args[mode],
        ],
        stdout=subprocess.PIPE,
        stderr=stream,
        text=True,
    )
    stdout = process.stdout
    assert stdout is not None

    def stop():
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=15)
        stdout.close()

    stack.callback(stop)
    endpoint = stdout.readline().strip()
    assert endpoint.startswith("https://localhost:"), log.read_text()
    return endpoint, ca.resolve()


@contextmanager
def kms_server(tmp_path, monkeypatch, kms_reject=(), mode=None):
    strict_pq = mode == "strict_pq"
    default_hybrid = mode in ("default_mlkem768", "default_mlkem1024")
    proxy_mode = "mlkem768" if mode == "default_mlkem768" else "hybrid"
    # Trust a per-run loopback certificate and provision only synthetic credentials.
    cert, private = tmp_path / "cert.pem", tmp_path / "server.key"
    if not strict_pq:
        config = tmp_path / "tls.conf"
        config.write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=server\n[dn]\n[server]\n"
            "subjectAltName=IP:127.0.0.1,DNS:localhost\nbasicConstraints=critical,CA:TRUE\n"
        )
        subprocess.run(
            [
                os.environ.get("ANTFLY_PQ_OPENSSL", "openssl"),
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-config",
                str(config),
                "-subj",
                "/CN=localhost",
                "-keyout",
                str(private),
                "-out",
                str(cert),
            ],
            capture_output=True,
            check=True,
            timeout=30,
        )
    secret, token = secrets.token_hex(32), secrets.token_hex(12)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", secret)
    monkeypatch.setenv("AWS_SESSION_TOKEN", token)
    recovery_secret, recovery_token = secrets.token_hex(32), secrets.token_hex(12)
    credentials = {"fixture": (secret, token), "recovery": (recovery_secret, recovery_token)}
    recovery_env = {
        **os.environ,
        "AWS_ACCESS_KEY_ID": "recovery",
        "AWS_SECRET_ACCESS_KEY": recovery_secret,
        "AWS_SESSION_TOKEN": recovery_token,
    }
    wrapped, calls, failures, denied = {}, [], [], set()
    reply_key, bindings = {}, {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                assert self.path == "/"
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                assert self.headers.get_all("Host") == [authority]
                access = verify_signature(self.headers, raw, credentials)
                request = json.loads(raw)
                operation = self.headers["X-Amz-Target"]
                key_id = request["KeyId"]
                assert key_id in (WRITER, BACKUP, RECOVERY)
                assert request["EncryptionAlgorithm"] == "SYMMETRIC_DEFAULT"
                context = request["EncryptionContext"]
                assert set(context) == {"antfly-envelope-v1"}
                assert len(bytes.fromhex(context["antfly-envelope-v1"])) == 32
                calls.append((operation, key_id))
                if key_id in denied or (access == "recovery" and key_id == WRITER):
                    self.send_error(403)
                    return
                if any(reject(operation, key_id) for reject in kms_reject):
                    self.send_error(403)
                    return
                bindings.setdefault(key_id, set()).add(context["antfly-envelope-v1"])
                response = {"KeyId": reply_key.get(key_id, key_id), "EncryptionAlgorithm": "SYMMETRIC_DEFAULT"}
                if operation == "TrentService.Encrypt":
                    plain = base64.b64decode(request["Plaintext"], validate=True)
                    assert len(plain) == 32
                    blob = base64.b64encode(secrets.token_bytes(160)).decode()
                    wrapped[blob] = (key_id, context, request["Plaintext"])
                    response["CiphertextBlob"] = blob
                else:
                    assert operation == "TrentService.Decrypt"
                    original, binding, value = wrapped[request["CiphertextBlob"]]
                    if original != key_id or context != binding:
                        self.send_error(400)
                        return
                    response["Plaintext"] = value
                payload = json.dumps(response).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/x-amz-json-1.1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except Exception as exc:
                failures.append(type(exc).__name__)
                self.send_error(500)

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, ExitStack() as proxies:
        endpoint = f"https://127.0.0.1:{server.server_port}"
        controls: dict[str, str] = {}
        upstream = f"http://127.0.0.1:{server.server_port}"
        identity = None
        if strict_pq or default_hybrid:
            if default_hybrid:
                proxy = os.environ.get("ANTFLY_KMS_TEST_TLS_PROXY")
                if not proxy:
                    pytest.skip("set ANTFLY_KMS_TEST_TLS_PROXY to the Go TLS fixture")
                identity = proxy, cert, private, cert
            else:
                identity = _kms_tls_identity(proxies, tmp_path)
            endpoint, cert = _start_kms_tls_proxy(proxies, tmp_path, upstream, identity, mode=proxy_mode)
        else:
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.minimum_version = ssl.TLSVersion.TLSv1_2
            if mode is not None:
                tls.maximum_version = mode
            tls.load_cert_chain(cert, private)
            server.socket = tls.wrap_socket(server.socket, server_side=True)
        authority = urlsplit(endpoint).netloc
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def ring(name, arn, *, cipher=None, tls_control=None):
            path = tmp_path / f"{name}.json"
            if tls_control is not None:
                assert (default_hybrid and tls_control == "classical") or (
                    strict_pq and tls_control in ("classical", "mlkem768", "classical-auth")
                )
                assert identity is not None
                if tls_control not in controls:
                    controls[tls_control], _ = _start_kms_tls_proxy(
                        proxies, tmp_path, upstream, identity, mode=tls_control
                    )
            options = {
                "endpoint": controls[tls_control] if tls_control else endpoint,
                "ca_file": str(cert),
            }
            # The Python TLS control is classical. Opt in only on this
            # loopback fixture. The default policy is exercised separately.
            if not default_hybrid:
                options["tls_key_exchange"] = "require_mlkem1024_mldsa87" if strict_pq else "compatible"
            entry = {"id": arn, "aws_kms": options}
            if cipher is not None:
                entry["cipher"] = cipher
            path.write_text(json.dumps({"active": arn, "keys": [entry]}))
            return path

        try:
            yield ring, calls, denied, reply_key, bindings, recovery_env
        finally:
            server.shutdown()
            thread.join()
        assert not failures
    if strict_pq or default_hybrid:
        # Check every request after the proxies exit, including retries and
        # denied operations. A rejected control must reach TLS but never KMS.
        assert calls
        lines = (tmp_path / f"{proxy_mode}-tls.log").read_text().splitlines()
        groups = [line.partition("POST ")[2] for line in lines if "POST " in line]
        expected = "X25519MLKEM768" if proxy_mode == "mlkem768" else "SecP384r1MLKEM1024"
        assert groups == [expected] * len(calls)
        for control in controls:
            log = (tmp_path / f"{control}-tls.log").read_text()
            assert "ClientHello for " in log
            assert "POST " not in log
