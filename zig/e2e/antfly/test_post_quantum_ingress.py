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

import os
import shutil
import subprocess
from pathlib import Path
from urllib.parse import urlparse

import pytest

import conftest as harness


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    ("group", "certificate_key"),
    (
        ("X25519MLKEM768", "rsa:2048"),
        ("SecP384r1MLKEM1024", "rsa:2048"),
        ("SecP384r1MLKEM1024", "ML-DSA-87"),
    ),
)
def test_hybrid_tls_proxy_for_http_and_pgwire(tmp_path, group, certificate_key):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    psql = os.environ.get("ANTFLY_PSQL") or shutil.which("psql")
    if not all((haproxy, openssl, psql)):
        pytest.skip("Requires HAProxy, OpenSSL 3.5+ and PostgreSQL 17+ psql")

    groups = subprocess.run(
        [openssl, "list", "-tls1_3", "-tls-groups"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    supported_groups = groups.stdout.strip().split(":")
    if groups.returncode or group not in supported_groups:
        pytest.skip(f"The OpenSSL command must support {group}")

    pq_certificate = certificate_key == "ML-DSA-87"
    if pq_certificate:
        signatures = subprocess.run(
            [openssl, "list", "-tls-signature-algorithms"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if signatures.returncode or "mldsa87" not in signatures.stdout.strip().split(
            ":"
        ):
            pytest.skip("The OpenSSL command must support ML-DSA-87 in TLS")

    cert = tmp_path / "certificate.pem"
    key = tmp_path / "private.pem"
    ca_cert = cert
    certificate_request = tmp_path / "request.pem" if pq_certificate else cert
    subprocess.run(
        [
            openssl,
            "req",
            *(["-new"] if pq_certificate else ["-x509", "-days", "1"]),
            "-newkey",
            certificate_key,
            "-nodes",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-keyout",
            str(key),
            "-out",
            str(certificate_request),
        ],
        check=True,
        capture_output=True,
        timeout=15,
    )
    if pq_certificate:
        ca_cert = tmp_path / "ca.pem"
        ca_key = tmp_path / "ca-key.pem"
        subprocess.run(
            [
                openssl,
                "req",
                "-x509",
                "-newkey",
                certificate_key,
                "-nodes",
                "-subj",
                "/CN=Antfly PQ test CA",
                "-days",
                "1",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-keyout",
                str(ca_key),
                "-out",
                str(ca_cert),
            ],
            check=True,
            capture_output=True,
            timeout=15,
        )
        subprocess.run(
            [
                openssl,
                "x509",
                "-req",
                "-in",
                str(certificate_request),
                "-CA",
                str(ca_cert),
                "-CAkey",
                str(ca_key),
                "-set_serial",
                "2",
                "-days",
                "1",
                "-copy_extensions",
                "copy",
                "-out",
                str(cert),
            ],
            check=True,
            capture_output=True,
            timeout=15,
        )
    pem = tmp_path / "proxy.pem"
    pem.write_bytes(cert.read_bytes() + key.read_bytes())

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")
    server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    success = False
    try:
        with harness.LoopbackPortReservations("127.0.0.1") as ports:
            http = ports.reserve()
            pg = ports.reserve()
        config = Path(__file__).resolve().parents[3] / "devops/haproxy/antfly-pq.cfg"
        env = {
            **os.environ,
            "ANTFLY_PQ_API_BIND": f"127.0.0.1:{http}",
            "ANTFLY_PQ_PGWIRE_BIND": f"127.0.0.1:{pg}",
            "ANTFLY_PQ_CERT_PEM": str(pem),
            "ANTFLY_PQ_API_BACKEND_PORT": str(server.port),
            "ANTFLY_PQ_PGWIRE_BACKEND_PORT": str(server.pgwire_port),
        }
        env.pop("ANTFLY_PQ_TLS_GROUP", None)
        if group != "X25519MLKEM768":
            env["ANTFLY_PQ_TLS_GROUP"] = group
        if group == "X25519MLKEM768":
            for unsafe_groups in ("X25519", "X25519MLKEM768:X25519"):
                invalid = subprocess.run(
                    [haproxy, "-c", "-f", str(config)],
                    env={**env, "ANTFLY_PQ_TLS_GROUP": unsafe_groups},
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                assert invalid.returncode != 0
                assert "ANTFLY_PQ_TLS_GROUP must be" in invalid.stderr
        proxy_log = tmp_path / "haproxy.log"
        with (
            proxy_log.open("w") as logs,
            subprocess.Popen(
                [haproxy, "-db", "-f", str(config)],
                env=env,
                stdout=logs,
                stderr=subprocess.STDOUT,
            ) as proxy,
        ):
            try:
                for port in (http, pg):
                    assert harness.wait_for_listener(f"tcp://127.0.0.1:{port}")

                def handshake(port, protocol, group, request="", sigalgs=None):
                    return subprocess.run(
                        [
                            openssl,
                            "s_client",
                            "-brief",
                            "-tls1_3",
                            "-ign_eof",
                            "-connect",
                            f"127.0.0.1:{port}",
                            "-alpn",
                            protocol,
                            "-groups",
                            group,
                            "-verify_return_error",
                            "-verify_hostname",
                            "localhost",
                            "-CAfile",
                            str(ca_cert),
                            *(["-sigalgs", sigalgs] if sigalgs else []),
                        ],
                        input=request,
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )

                path = urlparse(server.api_url).path + "/status"
                response = handshake(
                    http,
                    "http/1.1",
                    group,
                    f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                assert group in response.stderr
                assert "TLS_AES_256_GCM_SHA384" in response.stderr
                assert "Verification: OK" in response.stderr
                if pq_certificate:
                    assert "Signature type: mldsa87" in response.stderr
                assert response.stdout.startswith(("HTTP/1.1 200 ", "HTTP/1.1 401 "))

                if group == "SecP384r1MLKEM1024":
                    cli_env = {
                        **os.environ,
                        "ANTFLY_URL": f"https://localhost:{http}",
                        "ANTFLY_TLS_KEY_EXCHANGE": "require_mlkem1024_mldsa87",
                        "ANTFLY_TLS_CA_FILE": str(ca_cert),
                        "ANTFLY_USERNAME": "admin",
                        "ANTFLY_PASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD,
                        "ANTFLY_AGENT_MODE": "1",
                    }
                    cli_env.pop("ANTFLY_TOKEN", None)
                    command = [binary, "sql", "--statement", "SELECT 4242"]
                    native = subprocess.run(
                        command, env=cli_env, capture_output=True, text=True, timeout=40
                    )
                    if pq_certificate:
                        assert native.returncode == 0, native.stderr + native.stdout
                        assert "4242" in native.stdout, native.stdout
                        wrong_issuer = subprocess.run(
                            command,
                            env={**cli_env, "ANTFLY_TLS_CA_FILE": str(cert)},
                            capture_output=True,
                            text=True,
                            timeout=20,
                        )
                        assert wrong_issuer.returncode != 0
                    else:
                        assert native.returncode != 0
                        assert "4242" not in native.stdout

                psql_env = os.environ.copy()
                if group == "SecP384r1MLKEM1024":
                    client_tls_config = tmp_path / "psql-openssl.cnf"
                    client_tls_config.write_text(
                        "config_diagnostics = 1\n"
                        "openssl_conf = openssl_init\n"
                        "[openssl_init]\nssl_conf = ssl_configuration\n"
                        "[ssl_configuration]\nsystem_default = antfly_tls\n"
                        f"[antfly_tls]\nGroups = {group}\n",
                        encoding="utf-8",
                    )
                    psql_env["OPENSSL_CONF"] = str(client_tls_config)
                result = subprocess.run(
                    [psql, "-XAtw", "-v", "ON_ERROR_STOP=1", "-c", "SELECT 42"],
                    env={
                        **psql_env,
                        "PGHOST": "localhost",
                        "PGHOSTADDR": "127.0.0.1",
                        "PGPORT": str(pg),
                        "PGDATABASE": "default",
                        "PGUSER": "admin",
                        "PGPASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD,
                        "PGCONNECT_TIMEOUT": "5",
                        "PGSSLNEGOTIATION": "direct",
                        "PGSSLMODE": "verify-full",
                        "PGSSLROOTCERT": str(ca_cert),
                        "PGGSSENCMODE": "disable",
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                assert result.returncode == 0, result.stderr
                assert result.stdout.strip() == "42"

                disallowed = ["X25519"]
                if (
                    group == "SecP384r1MLKEM1024"
                    and "X25519MLKEM768" in supported_groups
                ):
                    disallowed.append("X25519MLKEM768")
                for port, protocol in ((http, "http/1.1"), (pg, "postgresql")):
                    for offered_group in disallowed:
                        rejected = handshake(port, protocol, offered_group)
                        assert rejected.returncode != 0
                        assert "handshake failure" in rejected.stderr, rejected.stderr
                    if pq_certificate:
                        rejected = handshake(
                            port, protocol, group, sigalgs="rsa_pss_rsae_sha256"
                        )
                        assert rejected.returncode != 0
                        assert "handshake failure" in rejected.stderr, rejected.stderr
            except BaseException as failure:
                failure.add_note(proxy_log.read_text())
                raise
            finally:
                if proxy.poll() is None:
                    proxy.terminate()
                    try:
                        proxy.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proxy.kill()
        success = True
    finally:
        server.stop(test_failed=not success)
