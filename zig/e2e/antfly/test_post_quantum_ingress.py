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
def test_hybrid_tls_proxy_for_http_and_pgwire(tmp_path):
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
    if groups.returncode or "X25519MLKEM768" not in groups.stdout:
        pytest.skip("The OpenSSL command must support X25519MLKEM768")

    cert = tmp_path / "certificate.pem"
    key = tmp_path / "private.pem"
    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-days",
            "1",
            "-keyout",
            str(key),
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

                def handshake(port, protocol, group, request=""):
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
                            str(cert),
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
                    "X25519MLKEM768",
                    f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                assert "X25519MLKEM768" in response.stderr
                assert "Verification: OK" in response.stderr
                assert response.stdout.startswith(("HTTP/1.1 200 ", "HTTP/1.1 401 "))

                result = subprocess.run(
                    [psql, "-XAtw", "-v", "ON_ERROR_STOP=1", "-c", "SELECT 42"],
                    env={
                        **os.environ,
                        "PGHOST": "localhost",
                        "PGHOSTADDR": "127.0.0.1",
                        "PGPORT": str(pg),
                        "PGDATABASE": "default",
                        "PGUSER": "admin",
                        "PGPASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD,
                        "PGCONNECT_TIMEOUT": "5",
                        "PGSSLNEGOTIATION": "direct",
                        "PGSSLMODE": "verify-full",
                        "PGSSLROOTCERT": str(cert),
                        "PGGSSENCMODE": "disable",
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                assert result.returncode == 0, result.stderr
                assert result.stdout.strip() == "42"

                for port, protocol in ((http, "http/1.1"), (pg, "postgresql")):
                    rejected = handshake(port, protocol, "X25519")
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
