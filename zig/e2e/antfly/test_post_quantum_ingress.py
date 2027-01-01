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

import json
import os
import secrets
import select
import shutil
import signal
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import urlparse

import pytest
import requests

import conftest as harness
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, embedded_markers
from process_lifecycle import metadata_quorum_leader_id
from test_backup_restore import (
    PgwireBackupCluster,
    ThreeByThreeBackupCluster,
    _assert_group_local_rows,
    _assert_table_protection,
    _batch_cluster_docs_when_writable,
    _check_reopened_catalog_account,
    _create_cluster_table_when_admitted,
    _lookup_doc_from_url,
    _seed_cluster_docs_when_writable,
    _rotate_stopped_metadata,
    _rotate_stopped_replica_stores,
)


def _tls_handshake(
    openssl, ca_cert, port, protocol, group, request="", sigalgs=None, client_pem=None
):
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
            *(
                ["-cert", str(client_pem), "-key", str(client_pem)]
                if client_pem
                else []
            ),
        ],
        input=request,
        capture_output=True,
        text=True,
        timeout=10,
    )


def _require_tls_support(openssl, group, pq_certificate):
    groups = subprocess.run(
        [openssl, "list", "-tls1_3", "-tls-groups"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    supported_groups = groups.stdout.strip().split(":")
    if groups.returncode or group not in supported_groups:
        pytest.skip(f"The OpenSSL command must support {group}")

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

    return supported_groups


def _tls_certificate(
    tmp_path, openssl, certificate_key, *, issuer="Antfly PQ test CA", authority=None
):
    signed = certificate_key == "ML-DSA-87" or authority is not None
    cert = tmp_path / "certificate.pem"
    key = tmp_path / "private.pem"
    ca_cert = cert
    certificate_request = tmp_path / "request.pem" if signed else cert
    subprocess.run(
        [
            openssl,
            "req",
            *(["-new"] if signed else ["-x509", "-days", "1"]),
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
    if signed and authority is None:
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
                f"/CN={issuer}",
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
    if signed:
        if authority is not None:
            ca_cert = authority / "ca.pem"
            ca_key = authority / "ca-key.pem"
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
                "3" if authority is not None else "2",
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

    return ca_cert, cert, pem


def _go_tls_probe(port, ca_cert, group, certificate_key, accepted):
    if probe := os.environ.get("ANTFLY_GO_TLS_PROBE"):
        result = subprocess.run(
            [
                probe,
                "-test.v",
                "-test.run=^TestGoHybridIngress$",
                "--",
                "hybrid-ingress",
                str(port),
                str(ca_cert),
                group,
                certificate_key,
                "allow" if accepted else "deny",
            ],
            env={
                **os.environ,
                "GODEBUG": "tlsauth=pq" if certificate_key == "ML-DSA-87" else "",
            },
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert result.returncode == 0, result.stderr + result.stdout
        # Go versions without the ML-DSA tests otherwise exit
        # successfully after selecting zero tests.
        assert (
            f"verified Go SDK hybrid ingress {group} {certificate_key}" in result.stdout
        ), result.stdout + result.stderr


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

    pq_certificate = certificate_key == "ML-DSA-87"
    supported_groups = _require_tls_support(openssl, group, pq_certificate)
    ca_cert, cert, pem = _tls_certificate(tmp_path, openssl, certificate_key)

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")
    server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    client_binary = os.environ.get("ANTFLY_TLS_CLIENT_BIN", binary)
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

                path = urlparse(server.api_url).path + "/status"
                response = _tls_handshake(
                    openssl,
                    ca_cert,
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

                _go_tls_probe(http, ca_cert, group, certificate_key, True)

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
                    command = [client_binary, "sql", "--statement", "SELECT 4242"]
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
                        rejected = _tls_handshake(
                            openssl, ca_cert, port, protocol, offered_group
                        )
                        assert rejected.returncode != 0
                        assert "handshake failure" in rejected.stderr, rejected.stderr
                    if pq_certificate:
                        rejected = _tls_handshake(
                            openssl,
                            ca_cert,
                            port,
                            protocol,
                            group,
                            sigalgs="rsa_pss_rsae_sha256",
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


def _register_checkpoint_node(
    client, admin_urls, leader, node_id, deadline, rediscover
):
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, f"metadata writes stalled at node {node_id}"
        response = client.post(
            admin_urls[leader] + "/internal/v1/nodes",
            json={"node_id": node_id, "role": "data"},
            headers=harness.internal_service_headers(),
            timeout=min(8, remaining),
        )
        if response.status_code == 202:
            return leader
        # A leadership hint alone cannot exclude a partially applied
        # registration. Only an explicit rejection permits another POST.
        outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
        rejected = (
            response.headers.get("X-Antfly-Metadata-Mutation-Not-Admitted", "").lower()
            == "true"
        )
        assert response.status_code == 503 and (
            outcome == "not-applied-v1"
            or (rejected and outcome in (None, "not-proposed-v1"))
        ), (node_id, response.status_code, outcome, response.text)
        time.sleep(min(1, max(0, deadline - time.monotonic())))
        leader = rediscover(deadline)
        assert leader is not None, f"no quorum for node {node_id}"


@pytest.mark.parametrize(
    "outcome,not_admitted,retry",
    [
        ("not-applied-v1", False, True),
        (None, True, True),
        ("not-proposed-v1", True, True),
        ("unknown-v1", True, False),
        ("committed-v1", False, False),
        (None, False, False),
    ],
)
def test_checkpoint_registration_requires_a_proven_refusal(
    monkeypatch, outcome, not_admitted, retry
):
    from unittest.mock import Mock

    monkeypatch.setattr(time, "sleep", lambda _: None)
    monkeypatch.setattr(harness, "internal_service_headers", dict)
    response = requests.Response()
    response.status_code = 503
    response._content = b"metadata authority unavailable"
    if outcome:
        response.headers["X-Antfly-Raft-Mutation-Outcome"] = outcome
    if not_admitted:
        response.headers["X-Antfly-Metadata-Mutation-Not-Admitted"] = "true"
    client = Mock(spec=requests.Session)
    client.post.side_effect = [response, Mock(status_code=202)]
    deadline = time.monotonic() + 10
    rediscover = Mock(return_value=3)
    args = (client, {1: "http://one", 3: "http://three"}, 1, 17, deadline, rediscover)
    if retry:
        assert _register_checkpoint_node(*args) == 3
        rediscover.assert_called_once_with(deadline)
        first, second = client.post.call_args_list
        assert first.args == ("http://one/internal/v1/nodes",)
        assert second.args == ("http://three/internal/v1/nodes",)
        assert (
            first.kwargs["json"]
            == second.kwargs["json"]
            == {
                "node_id": 17,
                "role": "data",
            }
        )
    else:
        with pytest.raises(AssertionError):
            _register_checkpoint_node(*args)
        rediscover.assert_not_called()
        client.post.assert_called_once()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "hosted_agents", [False, True], ids=["checkpoint", "hosted-agents"]
)
def test_metadata_raft_requires_post_quantum_tls(tmp_path, hosted_agents):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    if not haproxy or not openssl:
        pytest.skip("Requires HAProxy and OpenSSL with ML-KEM-1024 and ML-DSA-87")
    group = "SecP384r1MLKEM1024"
    _require_tls_support(openssl, group, pq_certificate=True)
    ca, _, pem = _tls_certificate(tmp_path, openssl, "ML-DSA-87")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")

    node_ids = (1, 2, 3)
    with harness.LoopbackPortReservations("127.0.0.1") as ports, ExitStack() as stack:
        raft_ports = dict(zip(node_ids, ports.reserve_many(3), strict=True))
        proxy_ports = dict(zip(node_ids, ports.reserve_many(3), strict=True))
        admin_ports = dict(zip(node_ids, ports.reserve_many(3), strict=True))
        control_ports = dict(zip(node_ids, ports.reserve_many(3), strict=True))
        health_ports = dict(zip(node_ids, ports.reserve_many(3), strict=True))
        stack.enter_context(
            _raft_tls_proxy(
                haproxy,
                tmp_path / "control",
                pem,
                group,
                [(control_ports[i], admin_ports[i]) for i in node_ids],
                lambda start: ports.handoff_to(tuple(control_ports.values()), start),
                peer_log=True,
            )
        )
        admin_urls = {i: f"http://127.0.0.1:{admin_ports[i]}" for i in node_ids}
        config = tmp_path / "cluster.json"
        config.write_text(
            json.dumps(
                {
                    "metadata": {
                        "orchestration_urls": {
                            i: f"https://localhost:{control_ports[i]}" for i in node_ids
                        },
                        "raft_urls": {
                            i: f"https://localhost:{proxy_ports[i]}" for i in node_ids
                        },
                    }
                }
            ),
            encoding="utf-8",
        )
        env = {
            **os.environ,
            "ANTFLY_RAFT_TLS_KEY_EXCHANGE": "require_mlkem1024_mldsa87",
            "ANTFLY_RAFT_TLS_CA_FILE": str(ca),
        }

        if hosted_agents:
            agent_config = json.loads(config.read_text())
            agent_config["inference"] = {"api_url": "http://127.0.0.1:1"}
            config.write_text(json.dumps(agent_config), encoding="utf-8")
            from test_encrypted_volume_recovery import keyring

            rings = {
                role: keyring(tmp_path / f"{role}.json", role)
                for role in ("WAL", "METADATA")
            }
            agent_incarnation = secrets.token_hex(16)
            env["ANTFLY_QUEPAXA_PEER_KEY"] = secrets.token_hex(32)
            for role, ring in rings.items():
                env[f"ANTFLY_QUEPAXA_{role}_KEYRING"] = str(ring)

        def stop(process):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

        def proxy(tls_group, *, reserved=False):
            def start_process(start):
                if reserved:
                    return ports.handoff_to(tuple(proxy_ports.values()), start)
                return start()

            return _raft_tls_proxy(
                haproxy,
                tmp_path / tls_group,
                pem,
                tls_group,
                [(proxy_ports[i], raft_ports[i]) for i in node_ids],
                start_process,
                peer_log=True,
            )

        processes = {}

        def quorum(remaining, deadline=None):
            statuses = []
            for i in remaining:
                budget = 1 if deadline is None else min(1, deadline - time.monotonic())
                if budget <= 0:
                    return None
                response = requests.get(
                    admin_urls[i] + "/metadata/v1/status", timeout=budget
                )
                response.raise_for_status()
                statuses.append(response.json())
            return metadata_quorum_leader_id(statuses, cluster_size=len(node_ids))

        def wait_for_quorum(remaining, *, until=None):
            deadline = time.monotonic() + 20
            if until is not None:
                deadline = min(deadline, until)
            while time.monotonic() < deadline:
                try:
                    if leader := quorum(remaining, deadline):
                        return leader
                except (requests.ConnectionError, requests.Timeout):
                    # Retry only the read-only readiness probe within its deadline.
                    if time.monotonic() >= deadline:
                        raise
                assert all(processes[i].poll() is None for i in remaining)
                time.sleep(0.1)
            return None

        def start_voters(members, *, recover=False):
            for i in members:
                node = tmp_path / str(i)
                node.mkdir(exist_ok=recover)
                log = stack.enter_context((node / "metadata.log").open("a"))
                command = [
                    binary,
                    "metadata",
                    "--id",
                    str(i),
                    "--config",
                    str(config),
                    "--data-dir",
                    str(node / "data"),
                    "--api-host",
                    "127.0.0.1",
                    "--api-port",
                    str(admin_ports[i]),
                    "--health",
                    "true",
                    "--health-port",
                    str(health_ports[i]),
                    "--raft-host",
                    "127.0.0.1",
                    "--raft-port",
                    str(raft_ports[i]),
                    "--raft-tick-ms",
                    "50",
                    "--replica-root-dir",
                    str(node / "replicas"),
                    "--replica-catalog-path",
                    str(node / "catalog"),
                    "--snapshot-root-dir",
                    str(node / "snapshots"),
                ]
                if hosted_agents:
                    profile = {
                        "group": 901,
                        "incarnation": agent_incarnation,
                        "mode": "recover" if recover else "provision",
                    }
                    if i == 2 and not recover:
                        profile["claim_from_generation"] = 0
                    profile_path = node / "agents.json"
                    profile_path.write_text(json.dumps(profile))
                    command += ["--quepaxa-agents", str(profile_path)]
                if recover:
                    ports.ensure_reserved(
                        raft_ports[i], admin_ports[i], health_ports[i]
                    )
                processes[i] = ports.handoff_to(
                    (raft_ports[i], admin_ports[i], health_ports[i]),
                    lambda: subprocess.Popen(
                        command, cwd=node, env=env, stdout=log, stderr=subprocess.STDOUT
                    ),
                )
                stack.callback(stop, processes[i])
            for i in members:
                assert harness.wait_for_server(
                    admin_urls[i],
                    path="/metadata/v1/status",
                    processes=[("metadata", processes[i])],
                ), (tmp_path / str(i) / "metadata.log").read_text()

        with proxy("X25519", reserved=True) as rejected:
            start_voters(node_ids)
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                assert quorum(node_ids) is None
                if "no suitable key share" in rejected.read_text():
                    break
                time.sleep(0.1)
            else:
                pytest.fail(
                    f"No classical Raft TLS rejection observed:\n{rejected.read_text()}"
                )

        with proxy(group) as accepted:
            leader = wait_for_quorum(node_ids)
            assert leader is not None, accepted.read_text()

            if hosted_agents:
                worker_log = tmp_path / "2" / "metadata.log"
                assert wait_until(
                    lambda: (
                        "agent worker assigned group=901 node=2 generation="
                        in worker_log.read_text()
                    ),
                    timeout_s=45,
                ), "\n".join(
                    (tmp_path / str(i) / "metadata.log").read_text() for i in node_ids
                )
                jobs = [f"{admin_urls[i]}/db/v1/agents/research/jobs" for i in node_ids]
                query = f"Verify durable agent storage {secrets.token_hex(16)}"
                created = requests.post(
                    jobs[1],
                    json={
                        "request": {
                            "query": query,
                            "queries": [{"table": "fixture"}],
                            "generator": {"provider": "antfly", "model": "fixture"},
                        }
                    },
                    timeout=15,
                )
                assert created.status_code == 202, created.text
                job_id = created.json()["job_id"]

                # The designated worker can go offline. A remote voter must
                # still recover the durable job through the agent peer route.
                stop(processes[2])
                survivors = (1, 3)

                def verify_job_on_quorum(members):
                    assert wait_for_quorum(members) in members, accepted.read_text()
                    peer_trace_start = len(accepted.read_text())
                    for i in members:
                        response = requests.get(f"{jobs[i - 1]}/{job_id}", timeout=10)
                        assert response.status_code == 200, response.text
                        assert response.json()["job_id"] == job_id, response.text
                        assert response.json()["query"] == query, response.text

                    assert wait_until(
                        lambda: any(
                            _strict_peer_requests(
                                accepted.read_text()[peer_trace_start:],
                                '"POST /quepaxa/v1/peer ',
                            )
                        ),
                        timeout_s=10,
                    ), accepted.read_text()

                verify_job_on_quorum(survivors)
                for i in survivors:
                    stop(processes[i])
                roots = {
                    i: tmp_path / str(i) / "replicas.quepaxa-agents" for i in node_ids
                }
                check_reopened = _rotate_stopped_metadata(
                    binary,
                    tmp_path,
                    agent_incarnation,
                    roots,
                    list(processes.values()),
                    env,
                    rings,
                    2,
                    tuple(embedded_markers(query.encode())),
                    agent_group=901,
                )
                # Neither a new placement nor a new worker claim may recreate
                # the job. Require the retained worker and one survivor.
                recovered = (2, 3)
                start_voters(recovered, recover=True)
                verify_job_on_quorum(recovered)
                check_reopened(recovered)
                return

            def read_routing_snapshot(i):
                response = requests.get(
                    admin_urls[i] + "/metadata/v1/catalog/routing-snapshot", timeout=10
                )
                assert response.ok, (i, response.status_code, response.text)

            with ThreadPoolExecutor(max_workers=9) as readers:
                list(readers.map(read_routing_snapshot, node_ids * 4))

            lagging = next(i for i in node_ids if i != leader)
            # Exceed the default metadata log retention and compaction interval.
            expected_nodes = range(10_000, 11_650)

            def compacted():
                response = requests.get(
                    f"http://127.0.0.1:{health_ports[leader]}/metrics", timeout=2
                )
                response.raise_for_status()
                return any(
                    float(line.split()[1]) > 0
                    for line in response.text.splitlines()
                    if line.startswith(
                        "antfly_raft_snapshot_compaction_completions_total "
                    )
                )

            # Keep the follower before the compacted log boundary. Restoring
            # it from the remaining log alone cannot recover all these nodes.
            processes[lagging].send_signal(signal.SIGSTOP)
            try:
                deadline = time.monotonic() + 240
                available = [i for i in node_ids if i != lagging]
                with requests.Session() as client:
                    for node_id in expected_nodes:
                        leader = _register_checkpoint_node(
                            client,
                            admin_urls,
                            leader,
                            node_id,
                            deadline,
                            lambda end: wait_for_quorum(available, until=end),
                        )
                assert wait_until(compacted, timeout_s=45), (
                    "metadata log did not compact"
                )
            finally:
                if processes[lagging].poll() is None:
                    processes[lagging].send_signal(signal.SIGCONT)

            def uploaded_snapshot():
                trace = accepted.read_text()
                return any(
                    listener == f"peer{lagging - 1}~"
                    for version in ("v1", "v2")
                    for _, listener in _strict_peer_requests(
                        trace, f'"POST /raft/{version}/snapshot/upload/'
                    )
                )

            assert wait_until(uploaded_snapshot, timeout_s=45), (
                "the strict TLS listener for the lagging voter received no snapshot"
            )

            def caught_up():
                response = requests.get(
                    admin_urls[lagging] + "/metadata/v1/admin/snapshot", timeout=3
                )
                if not response.ok:
                    return False
                restored = {int(node["node_id"]) for node in response.json()["nodes"]}
                return restored.issuperset(expected_nodes)

            assert wait_until(caught_up, timeout_s=45), (
                "lagging voter did not recover the metadata image"
            )
            stop(processes[leader])
            survivors = [i for i in node_ids if i != leader]
            successor = wait_for_quorum(survivors)
            assert successor in survivors, accepted.read_text()
            read_routing_snapshot(successor)
            assert any(_strict_peer_requests(accepted.read_text(), '"POST /raft/'))


def _strict_peer_requests(trace, route):
    """Validate the whole observed cut before reporting any successful calls."""
    # Callers can stop on the first hit or the first reused connection.
    # Validate even later calls to the same route in this observation.
    routes = (route,) if isinstance(route, str) else route
    accepted = []
    for line in trace.splitlines():
        if not any(candidate in line for candidate in routes):
            continue
        fields = line.split()
        if len(fields) < 3 or not line.endswith('"'):
            continue  # A live log can end part way through the last record.
        source, listener, status = fields[:3]
        if not (
            len(status) == 3
            and status.isascii()
            and status.isdecimal()
            and status.startswith("2")
        ):
            continue
        assert len(fields) == 9, "incomplete TLS evidence for a successful peer call"
        protocol, group, cipher = fields[3:6]
        assert protocol == "TLSv1.3", line
        assert group.upper() == "SECP384R1MLKEM1024", line
        assert cipher == "TLS_AES_256_GCM_SHA384", line
        accepted.append((source, listener))
    return accepted


def _observed_peer_route(logs, route):
    # Each issuer window can contain a successful call. Validate all
    # windows even when the route was already seen on the old issuer.
    found = False
    for log in logs:
        found |= bool(_strict_peer_requests(log.read_text(), route))
    return found


def test_peer_tls_trace_requires_negotiated_parameters(tmp_path):
    route = '"POST /raft/v1/batch '
    trace = (
        "127.0.0.1:41007 peer2~ 202 TLSv1.3 SecP384r1MLKEM1024 "
        'TLS_AES_256_GCM_SHA384 "POST /raft/v1/batch HTTP/1.1"'
    )
    assert list(_strict_peer_requests(trace, route)) == [("127.0.0.1:41007", "peer2~")]
    assert not list(_strict_peer_requests(trace.replace("202", "503"), route))
    assert not list(_strict_peer_requests(trace[:-1], route))
    for old, new in (
        ("TLSv1.3", "TLSv1.2"),
        ("SecP384r1MLKEM1024", "X25519MLKEM768"),
        ("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"),
    ):
        invalid = trace.replace(old, new)
        with pytest.raises(AssertionError):
            _strict_peer_requests(invalid, route)
        with pytest.raises(AssertionError):
            any(_strict_peer_requests(f"{trace}\n{invalid}", route))

    previous, current = tmp_path / "previous", tmp_path / "current"
    previous.write_text(trace)
    current.write_text(trace.replace("202", "503"))
    assert _observed_peer_route((previous, current), route)
    current.write_text(trace.replace("TLSv1.3", "TLSv1.2"))
    with pytest.raises(AssertionError):
        _observed_peer_route((previous, current), route)


@contextmanager
def _raft_tls_proxy(
    haproxy,
    directory,
    pem,
    group,
    listeners,
    start_process,
    *,
    snapshot_log=False,
    peer_log=False,
    cohort_log=False,
    idle_timeout_s=15,
):
    config, log = directory / "raft.cfg", directory / "raft.log"
    directory.mkdir()
    # Record only the operation, never the snapshot authorization headers.
    request_logging = (
        "    http-request set-var(txn.op) req.hdr(x-antfly-raft-snapshot-operation)\n"
        '    log-format "%[ssl_fc_protocol] %HM %HP %[var(txn.op)] %ST %[ssl_fc_curve]"\n'
        if snapshot_log
        else ""
    )
    if peer_log:
        assert not snapshot_log
        # Omit headers, query strings and request bodies from qualification logs.
        request_logging = (
            "    log-format '%ci:%cp %ft %ST %[ssl_fc_protocol] %[ssl_fc_curve] "
            '%[ssl_fc_cipher] "%HM %HP %HV"\'\n'
        )
    if cohort_log:
        assert not (snapshot_log or peer_log)
        # Each TLS listener owns one counter. Record an acknowledgement at
        # response time, then include the cumulative count in every record
        # so one missing access line cannot erase a successful approval.
        request_logging = (
            "    stick-table type integer size 1 store gpc0\n"
            "    http-request track-sc0 int(1)\n"
            "    http-request set-var(txn.approval) bool(true) if { method POST } "
            "{ path -m str /raft/v2/managed-cohort/checkpoint-activation }\n"
            "    http-response sc-inc-gpc0(0) if { var(txn.approval) -m bool } { status 200 }\n"
            "    log-format '%ci:%cp [%tr] %ft %b/%s %TR/%Tw/%Tc/%Tr/%Ta %ST "
            'approvals=%[sc0_get_gpc0] "%HM %HP %HV"\'\n'
        )
    config.write_text(
        "global\n"
        "    log stdout format raw local0\n"
        "defaults\n"
        "    mode http\n"
        "    log global\n"
        "    option httplog\n"
        "    timeout connect 2s\n"
        f"    timeout client {idle_timeout_s}s\n"
        f"    timeout server {idle_timeout_s}s\n"
        + "".join(
            f"listen peer{index}\n"
            f"    bind 127.0.0.1:{port} ssl ssl-min-ver TLSv1.3 "
            f"crt {pem} curves {group} alpn http/1.1\n"
            f"{request_logging}"
            f"    server raft 127.0.0.1:{backend}\n"
            for index, (port, backend) in enumerate(listeners)
        ),
        encoding="utf-8",
    )
    with log.open("w") as output:

        def start():
            return subprocess.Popen(
                [haproxy, "-db", "-f", str(config)],
                stdout=output,
                stderr=subprocess.STDOUT,
            )

        process = start_process(start)
        try:
            for port, _ in listeners:
                assert harness.wait_for_listener(f"tcp://127.0.0.1:{port}"), (
                    log.read_text()
                )
            yield log
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


@pytest.fixture
def peer_disk(monkeypatch):
    """Keep the ordinary peer checks runnable without mounting a filesystem."""
    if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1":
        yield None, None
        return
    from encrypted_volumes import encrypted_disk
    from test_encrypted_volume_recovery import keyring

    with encrypted_disk("peer-recovery") as (mount, offline):
        monkeypatch.setenv("TMPDIR", str(mount))
        auth = keyring(mount.resolve() / "peer-auth.json", "test")
        monkeypatch.setenv("ANTFLY_AUTH_DIRECTORY_KEYRING", str(auth))
        for backend in ("RAFT", "QUEPAXA"):
            for role in ("PRIMARY", "WAL", "METADATA", "DATA", "DATA_SNAPSHOT"):
                monkeypatch.delenv(f"ANTFLY_{backend}_{role}_KEYRING", raising=False)
            monkeypatch.delenv(f"ANTFLY_{backend}_DATA_SNAPSHOT_SCOPE", raising=False)
        yield mount, offline


def _require_peer_listeners(log, route, listeners, *, offset=0):
    observed = set()

    def served_all():
        nonlocal observed
        with log.open("rb") as trace:
            trace.seek(offset)
            observed = {
                listener
                for _, listener in _strict_peer_requests(trace.read().decode(), route)
            }
        return listeners <= observed

    assert wait_until(served_all, timeout_s=15), (
        f"{log} missing {route!r} from {sorted(listeners - observed)}\n"
        f"{log.read_text()[-2000:]}"
    )


def test_recovered_peer_requires_fresh_tls_on_the_expected_listener(
    tmp_path, monkeypatch
):
    import sys

    # Run one polling cycle per assertion without waiting for an absent row.
    monkeypatch.setattr(sys.modules[__name__], "wait_until", lambda fn, **kwargs: fn())
    log = tmp_path / "peer.log"
    route = '"POST /raft/v1/batch '
    row = (
        "127.0.0.1:41007 peer2~ 202 TLSv1.3 SecP384r1MLKEM1024 "
        'TLS_AES_256_GCM_SHA384 "POST /raft/v1/batch HTTP/1.1"\n'
    )
    log.write_text(row)
    offset = log.stat().st_size
    for other in (
        row.replace("peer2~", "peer1~"),
        row.replace("/raft/v1/batch", "/quepaxa/v1/peer"),
        row.replace("202", "503"),
        row.replace("SecP384r1MLKEM1024", "X25519"),
    ):
        log.write_text(row + other)
        with pytest.raises(AssertionError):
            _require_peer_listeners(log, route, {"peer2~"}, offset=offset)
    log.write_text(row + row)
    _require_peer_listeners(log, route, {"peer2~"}, offset=offset)

    head = '"GET /metadata/v1/head '
    snapshot = '"GET /metadata/v1/catalog/routing-snapshot '
    for candidate in (head, snapshot):
        log.write_text(row + row.replace(route, candidate))
        _require_peer_listeners(log, (head, snapshot), {"peer2~"}, offset=offset)
    log.write_text(row + row.replace(route, '"GET /metadata/v1/capabilities '))
    with pytest.raises(AssertionError):
        _require_peer_listeners(log, (head, snapshot), {"peer2~"}, offset=offset)


def _remount_peer_cluster(
    cluster, offline, api, table, rows, shards, request, data_log
):
    """Require committed local state before and after losing every live process."""
    from encrypted_volumes import record_volume_evidence

    def check_voters(documents):
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=shards),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        _assert_group_local_rows(cluster, topology, documents)
        return topology

    table_id = cluster.table_ids[table]
    final = {
        (part["start_key"] or "0") + "-peer-marker": {"value": secrets.token_hex(32)}
        for part in cluster.last_metadata_snapshots[0]["ranges"]
        if part["table_id"] == table_id
    }
    assert len(final) == shards and not rows.keys() & final.keys()
    _seed_cluster_docs_when_writable(cluster, api, table, final)
    expected = {**rows, **final}
    # Check the marker rows separately so the retained rows cannot hide
    # two markers in one shard and an untested shard elsewhere.
    before = check_voters(final)
    _assert_group_local_rows(cluster, before, rows)
    for processes in (cluster.data_procs, cluster.metadata_procs):
        for proc in processes:
            proc.kill()
        for proc in processes:
            proc.wait(timeout=10)
    cluster.remount_stopped_volume(offline)
    markers = tuple(
        marker
        for row in final.values()
        for marker in embedded_markers(row["value"].encode())
    )
    inventory = []
    observed = _assert_table_protection(
        cluster, before[1], markers, inventory=inventory
    )
    assert len(observed) == 3 * (2 + 4 * shards)
    for node in cluster.data_node_ids:
        assert_voter_no_cleartext(cluster.root, node, markers)
    # Rotation restarts the catalog quorum with its successor keys on
    # both backends. Only the data processes are still stopped here.
    # A fresh account on any voter must not be able to pass the reopen test.
    cluster.process_env.pop("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD")
    _, _, rotated = _rotate_stopped_replica_stores(
        cluster, inventory, observed, shards=shards, peer_accounts=True
    )
    assert all(proc.poll() is None for proc in cluster.metadata_procs)
    assert all(proc.poll() is not None for proc in cluster.data_procs)
    offset = data_log.stat().st_size
    cluster.restart_crashed_nodes(metadata=False, indices=range(3))
    assert check_voters(expected) == before
    for endpoint in (*cluster.metadata_admin_urls, *cluster.data_urls):
        _check_reopened_catalog_account(endpoint)
    # Reopening read-only state does not establish that the new quorum can
    # still replicate after losing all cached connections and keys.
    fresh = {key: {"value": secrets.token_hex(32)} for key in final}
    _seed_cluster_docs_when_writable(cluster, api, table, fresh)
    assert check_voters({**expected, **fresh}) == before
    route = (
        '"POST /raft/v1/batch '
        if cluster.backend == "raft"
        else '"POST /quepaxa/v1/peer '
    )
    _require_peer_listeners(
        data_log, route, {"peer0~", "peer1~", "peer2~"}, offset=offset
    )
    record_volume_evidence(request)
    request.node.user_properties.append(
        ("peer_recovery", f"{cluster.backend}:{rotated}")
    )


def _routed_api_proxy(cluster, haproxy, directory, pem, group, *, reserved):
    """The advertised data endpoints use the same trust policy as replica RPCs."""
    if reserved:
        cluster.routed_api_ports = cluster.port_reservations.reserve_many(
            len(cluster.data_ports)
        )
    ports = cluster.routed_api_ports

    def start_process(start):
        if reserved:
            return cluster.port_reservations.handoff_to(ports, start)
        return start()

    return _raft_tls_proxy(
        haproxy,
        directory,
        pem,
        group,
        list(zip(ports, cluster.data_ports, strict=True)),
        start_process,
        peer_log=True,
        # An admitted SQL operation has a 30s foreground budget. The
        # public API proxy must allow the owner to return its disposition.
        idle_timeout_s=35,
    )


def _assert_sql_forwarding(cluster, session, log):
    """Only a fresh request to the issuing gateway proves the admitted SQL hop."""
    owner, gateway = cluster.data_api_urls[:2]
    opened = session.post(owner + "/sql/connections", json={}, timeout=40)
    assert opened.status_code == 200, opened.text
    connection = opened.json()["connection_id"]
    offset = log.stat().st_size
    result = session.post(
        gateway + "/sql",
        json={"statement": "SELECT 4242", "connection_id": connection},
        headers={"X-Antfly-Timeout-Ms": "30000"},
        timeout=40,
    )
    assert result.status_code == 200, result.text
    assert result.json()["rows"] == [["4242"]], result.text
    _require_peer_listeners(log, '"POST /db/v1/sql ', {"peer0~"}, offset=offset)
    closed = session.delete(owner + "/sql/connections/" + connection, timeout=40)
    assert closed.status_code == 200, closed.text


def _assert_statement_peer_tls(cluster, topology):
    """Require a successful metadata-to-data statement RPC for each group."""
    table_id, groups = topology
    (table,) = [
        row["name"]
        for row in cluster.last_metadata_snapshots[0]["tables"]
        if row["table_id"] == table_id
    ]
    assert groups
    trace = cluster.routed_api_log.read_text()
    for group in groups:
        route = f'"POST /internal/v1/groups/{group}/tables/{table}/statement-install '
        assert any(_strict_peer_requests(trace, route)), (
            f"missing authenticated statement installation for group {group}"
        )


def test_statement_tls_evidence_covers_each_physical_group(tmp_path):
    from types import SimpleNamespace

    trace = tmp_path / "routed.log"
    cluster = SimpleNamespace(
        routed_api_log=trace,
        last_metadata_snapshots=[{"tables": [{"table_id": 7, "name": "physical"}]}],
    )
    topology = 7, {11, 12}
    first = (
        "127.0.0.1:41007 peer2~ 200 TLSv1.3 SecP384r1MLKEM1024 "
        'TLS_AES_256_GCM_SHA384 "POST /internal/v1/groups/11/tables/physical/'
        'statement-install HTTP/1.1"\n'
    )
    second = first.replace("/11/", "/12/")
    for other in (
        first,
        second.replace("physical", "other"),
        second.replace("statement-install", "txn-status"),
        second.replace("200", "503"),
        second.replace("SecP384r1MLKEM1024", "X25519MLKEM768"),
    ):
        trace.write_text(first + other)
        with pytest.raises(AssertionError):
            _assert_statement_peer_tls(cluster, topology)
    trace.write_text(first + second)
    _assert_statement_peer_tls(cluster, topology)

    # A successful response on the expected group cannot clear a
    # subsequent request with weaker or missing negotiation evidence.
    for malformed in (
        first.replace("SecP384r1MLKEM1024", "X25519MLKEM768"),
        second.replace("TLS_AES_256_GCM_SHA384 ", ""),
    ):
        trace.write_text(first + second + malformed)
        with pytest.raises(AssertionError):
            _assert_statement_peer_tls(cluster, topology)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "isolated_data_issuer", [True, False], ids=["isolated-data-issuer", "full-cluster"]
)
def test_data_raft_requires_post_quantum_tls(
    tmp_path, isolated_data_issuer, peer_disk, request
):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    if not haproxy or not openssl:
        pytest.skip("Requires HAProxy and OpenSSL with ML-KEM-1024 and ML-DSA-87")
    group = "SecP384r1MLKEM1024"
    _require_tls_support(openssl, group, pq_certificate=True)
    ca, _, pem = _tls_certificate(tmp_path, openssl, "ML-DSA-87")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")
    # The metadata leader uses its Raft executor for statement ownership
    # and installation on the advertised data APIs. Both tiers therefore
    # need strict TLS. Only data voters need the separate data Raft issuer.
    data_ca, data_pem = ca, pem
    if isolated_data_issuer:
        issuer_dir = tmp_path / "data-issuer"
        issuer_dir.mkdir()
        raft_ca, _, data_pem = _tls_certificate(
            issuer_dir, openssl, "ML-DSA-87", issuer="Antfly data Raft CA"
        )
        data_ca = issuer_dir / "data-trust.pem"
        data_ca.write_bytes(ca.read_bytes() + raft_ca.read_bytes())

    with ExitStack() as resources, ExitStack() as data_proxy, requests.Session() as api:

        class TlsCluster(ThreeByThreeBackupCluster):
            def _write_config(self):
                super()._write_config()
                self.process_env.update(
                    ANTFLY_RAFT_TLS_KEY_EXCHANGE="require_mlkem1024_mldsa87",
                    ANTFLY_RAFT_TLS_CA_FILE=str(ca),
                )
                control_ports = self.port_reservations.reserve_many(3)
                self.meta_control_urls = [
                    f"https://localhost:{port}" for port in control_ports
                ]
                self.peer_ports = self.port_reservations.reserve_many(3)
                config = json.loads(self.config_path.read_text())
                metadata_peer_ports = self.port_reservations.reserve_many(3)
                proxy_ports = [*control_ports, *metadata_peer_ports]
                backend_ports = [*self.metadata_admin_ports, *self.metadata_raft_ports]
                config["metadata"]["raft_urls"] = {
                    peer: f"https://localhost:{port}"
                    for peer, port in enumerate(metadata_peer_ports, start=1)
                }
                config["metadata"]["orchestration_urls"] = dict(
                    enumerate(self.meta_control_urls, start=1)
                )
                self.config_path.write_text(json.dumps(config), encoding="utf-8")
                self.metadata_tls_log = resources.enter_context(
                    _raft_tls_proxy(
                        haproxy,
                        tmp_path / "metadata",
                        pem,
                        group,
                        list(zip(proxy_ports, backend_ports, strict=True)),
                        lambda start: self.port_reservations.handoff_to(
                            tuple(proxy_ports), start
                        ),
                        peer_log=True,
                    )
                )
                self.routed_api_log = resources.enter_context(
                    _routed_api_proxy(
                        self,
                        haproxy,
                        tmp_path / "routed-api",
                        pem,
                        group,
                        reserved=True,
                    )
                )
                self.first_data_log = data_proxy.enter_context(
                    self.data_proxy("data-first", group, reserved=True)
                )

            def _data_command(self, index):
                command = super()._data_command(index)
                for i, flag in enumerate(command):
                    if flag == "--metadata-api":
                        position = self.metadata_admin_urls.index(command[i + 1])
                        command[i + 1] = self.meta_control_urls[position]
                return [
                    "/usr/bin/env",
                    f"ANTFLY_RAFT_TLS_CA_FILE={data_ca}",
                    *command,
                    "--raft-advertise-url",
                    f"https://localhost:{self.peer_ports[index]}",
                    "--api-advertise-url",
                    f"https://localhost:{self.routed_api_ports[index]}",
                ]

            def data_proxy(self, name, tls_group, *, reserved=False):
                def start_process(start):
                    if reserved:
                        return self.port_reservations.handoff_to(self.peer_ports, start)
                    return start()

                return _raft_tls_proxy(
                    haproxy,
                    tmp_path / name,
                    data_pem,
                    tls_group,
                    list(zip(self.peer_ports, self.data_raft_ports, strict=True)),
                    start_process,
                    peer_log=True,
                )

        mount, offline = peer_disk
        cluster = TlsCluster(
            binary,
            root_parent=mount,
            auth_enabled=bool(mount),
            shared_bootstrap_admin=bool(mount),
            protect_primary=bool(mount),
            protect_raft_transfer=bool(mount),
            protect_raft_wal=bool(mount),
        )
        success = False
        try:

            def reuses_raft_connection(log):
                seen = set()
                for source, listener in _strict_peer_requests(
                    log.read_text(), '"POST /raft/v1/batch '
                ):
                    connection = (source, listener)
                    if connection in seen:
                        return True
                    seen.add(connection)
                return False

            table, key = "pq_data_raft", "z:document"
            api.auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
            _create_cluster_table_when_admitted(cluster, api, table, {"num_shards": 3})
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table), timeout_s=90
            )
            assert topology, cluster.debug_logs()
            _assert_statement_peer_tls(cluster, topology)
            rows = {
                (part["start_key"] or "0"): {"phase": "retained"}
                for part in cluster.last_metadata_snapshots[0]["ranges"]
                if part["table_id"] == topology[0]
            }
            assert len(rows) == 3 and key not in rows
            rows[key] = {"phase": "before"}
            _seed_cluster_docs_when_writable(cluster, api, table, rows)
            _assert_group_local_rows(cluster, topology, rows)
            _assert_sql_forwarding(cluster, api, cluster.routed_api_log)
            assert wait_until(
                lambda: reuses_raft_connection(cluster.first_data_log),
                timeout_s=10,
            ), cluster.first_data_log.read_text()
            assert wait_until(
                lambda: reuses_raft_connection(cluster.metadata_tls_log),
                timeout_s=10,
            ), cluster.metadata_tls_log.read_text()

            metadata_leader = cluster.metadata_stable_leader_id(timeout_s=30)
            assert metadata_leader is not None

            def snapshot():
                return cluster.metadata_snapshot(metadata_leader - 1)

            group_id = next(
                int(row["group_id"])
                for row in snapshot()["ranges"]
                if int(row["table_id"]) == cluster.table_ids[table]
                and row["start_key"] <= key
                and (row["end_key"] is None or key < row["end_key"])
            )

            def leader(excluded=0):
                return next(
                    (
                        int(row["leader_store_id"])
                        for row in snapshot()["merged_group_statuses"]
                        if int(row["group_id"]) == group_id
                        and row["leader_known"]
                        and int(row["leader_store_id"]) not in (0, excluded)
                    ),
                    None,
                )

            first = wait_until(leader, timeout_s=30)
            assert first in (4, 5, 6)
            data_proxy.close()
            with cluster.data_proxy("data-classical", "X25519") as rejected:
                cluster.data_procs[first - 4].kill()
                cluster.data_procs[first - 4].wait(timeout=10)
                assert wait_until(
                    lambda: "no suitable key share" in rejected.read_text(),
                    timeout_s=20,
                ), rejected.read_text()

            accepted = data_proxy.enter_context(
                cluster.data_proxy("data-recovered", group)
            )
            successor = wait_until(lambda: leader(first), timeout_s=45)
            assert successor in ({4, 5, 6} - {first}), accepted.read_text()
            assert wait_until(
                lambda: any(
                    _strict_peer_requests(accepted.read_text(), '"POST /raft/v1/batch ')
                ),
                timeout_s=10,
            )
            successor_url = cluster.data_api_urls[successor - 4]
            assert wait_until(
                lambda: (
                    _lookup_doc_from_url(api, successor_url, table, key, timeout_s=2)
                    == {"phase": "before"}
                ),
                timeout_s=30,
            )
            expected = {"phase": "after"}
            write = api.post(
                f"{successor_url}/tables/{table}/batch",
                json={"inserts": {key: expected}, "sync_level": "write"},
                timeout=30,
            )
            assert write.ok, write.text
            offset = accepted.stat().st_size
            cluster.restart_crashed_node(metadata=False, index=first - 4)
            restored = wait_until(
                lambda: cluster.fully_replicated_topology(table), timeout_s=90
            )
            assert restored == topology, cluster.debug_logs()
            rows[key] = expected
            _assert_group_local_rows(cluster, restored, rows)

            _require_peer_listeners(
                accepted, '"POST /raft/v1/batch ', {f"peer{first - 4}~"}, offset=offset
            )
            for base in cluster.data_api_urls:
                assert wait_until(
                    lambda: (
                        _lookup_doc_from_url(api, base, table, key, timeout_s=2)
                        == expected
                    ),
                    timeout_s=30,
                )
            if offline:
                _remount_peer_cluster(
                    cluster, offline, api, table, rows, 3, request, accepted
                )
            success = True
        finally:
            cluster.stop(test_failed=not success)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize("rolling", [False, True], ids=["cold", "rolling"])
def test_quepaxa_peers_require_post_quantum_tls(tmp_path, rolling, peer_disk, request):
    _exercise_peer_certificate_rotation(
        tmp_path, "quepaxa", rolling, peer_disk, request
    )


@pytest.mark.e2e_resource("antfly_process")
def test_data_raft_rolling_peer_tls(tmp_path, peer_disk, request):
    _exercise_peer_certificate_rotation(tmp_path, "raft", True, peer_disk, request)


def _require_routed_marker(cluster, api, base, table, key, expected, phase, **offline):
    observations = {}
    deadline = time.monotonic() + 30

    def matches():
        cluster.assert_processes_alive(**offline)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        try:
            response = api.get(
                f"{base}/tables/{table}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=min(5, remaining),
            )
        except (requests.ConnectionError, requests.Timeout) as err:
            reason = type(err).__name__
        else:
            if response.status_code not in (502, 503, 504):
                assert response.status_code == 200, (
                    phase,
                    key,
                    base,
                    response.status_code,
                )
                assert response.json() == expected, (phase, key, base)
                return True
            reason = f"HTTP {response.status_code}"
        observations[reason] = observations.get(reason, 0) + 1
        return False

    assert wait_until(matches, timeout_s=30), (
        f"after {phase}, row {key!r} at {base}, "
        f"observations={observations}\n{cluster.debug_logs()}"
    )


def test_routed_marker_waits_only_for_transient_read_failures(monkeypatch):
    import sys
    from unittest.mock import Mock

    monkeypatch.setattr(
        sys.modules[__name__], "wait_until", lambda fn, **_: any(fn() for _ in range(5))
    )
    expected = {"phase": "overlap"}
    cluster = Mock(spec=["assert_processes_alive", "debug_logs"])
    api = Mock()

    def check():
        _require_routed_marker(
            cluster, api, "https://gateway", "docs", "marker", expected, "rotate"
        )

    present = Mock(status_code=200)
    present.json.return_value = expected
    api.get.side_effect = [
        requests.Timeout(),
        Mock(status_code=502),
        Mock(status_code=503),
        Mock(status_code=504),
        present,
    ]
    check()
    assert api.get.call_count == 5
    for call in api.get.call_args_list:
        assert call.kwargs["params"] == {"consistency": "read_index"}
    for status in (200, 401, 403, 404, 409, 500):
        api.reset_mock()
        failure = Mock(status_code=status)
        failure.json.return_value = {"phase": "incorrect"}
        api.get.side_effect = [failure, present]
        with pytest.raises(AssertionError):
            check()
        api.get.assert_called_once()
        api.post.assert_not_called()


def _assert_rejected_peer_response(result, *, mutation):
    if mutation and result.status_code == 409:
        # A leader may have appended the marker before the failed vote.
        # Never replay it or claim a definite abort after reconnecting.
        if result.text.strip() != "write outcome unknown":
            outcome = result.json()
            assert outcome.get("code") == "transaction_outcome_unknown"
            assert outcome.get("retryable") is False
        return
    if result.status_code not in (502, 503, 504):
        # Report only known engine failures, never arbitrary upstream bodies.
        reason = None
        if result.status_code == 500 and mutation:
            try:
                payload = result.json()
            except ValueError:
                payload = None
            if isinstance(payload, dict) and payload.get("error") in (
                "QuorumUnavailable",
                "ReadUnavailable",
                "ReadSlotUnavailable",
                "ReadApplyBudgetExhausted",
                "ProposalBudgetExhausted",
                "InvalidTimelineOwner",
                "TlsAlert",
                "TlsCertificateNotVerified",
            ):
                reason = payload["error"]
        raise AssertionError(
            f"unexpected rejected peer response HTTP {result.status_code}, "
            f"engine failure={reason}"
        )


def test_rejected_peer_probe_preserves_uncertainty_and_rejects_internal_errors():
    def check(status, value, *, mutation=True):
        response = requests.Response()
        response.status_code = status
        response._content = value.encode()
        _assert_rejected_peer_response(response, mutation=mutation)

    for status in (502, 503, 504):
        check(status, "")
    check(409, "write outcome unknown")
    check(409, '{"code":"transaction_outcome_unknown","retryable":false}')
    with pytest.raises(AssertionError):
        check(409, '{"code":"transaction_outcome_unknown","retryable":true}')
    with pytest.raises(AssertionError):
        check(409, "write outcome unknown", mutation=False)
    for status in (200, 201, 202, 401, 403, 500):
        with pytest.raises(AssertionError, match=f"HTTP {status}") as rejected:
            check(status, '{"error":"unexpected payload"}')
        assert "unexpected payload" not in str(rejected.value)
    with pytest.raises(AssertionError, match="QuorumUnavailable"):
        check(500, '{"error":"QuorumUnavailable","message":"batch failed"}')


def _exercise_peer_certificate_rotation(tmp_path, engine, rolling, peer_disk, request):
    peer_rpc = (
        '"POST /raft/v1/batch ' if engine == "raft" else '"POST /quepaxa/v1/peer '
    )
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    if not haproxy or not openssl:
        pytest.skip("Requires HAProxy and OpenSSL with ML-KEM-1024 and ML-DSA-87")
    group = "SecP384r1MLKEM1024"
    _require_tls_support(openssl, group, pq_certificate=True)
    if not rolling:
        _require_tls_support(openssl, "X25519MLKEM768", pq_certificate=False)
    ca, _, pem = _tls_certificate(tmp_path, openssl, "ML-DSA-87")
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    new_ca, _, new_pem = _tls_certificate(
        replacement, openssl, "ML-DSA-87", issuer="Antfly successor CA"
    )
    overlap = tmp_path / "overlap.pem"
    overlap.write_bytes(ca.read_bytes() + new_ca.read_bytes())
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")

    with (
        ExitStack() as control_proxy,
        ExitStack() as metadata_proxy,
        ExitStack() as data_proxy,
        ExitStack() as routed_api,
        requests.Session() as api,
    ):

        class TlsCluster(ThreeByThreeBackupCluster):
            def _write_config(self):
                super()._write_config()
                self.process_env.update(
                    ANTFLY_RAFT_TLS_KEY_EXCHANGE="require_mlkem1024_mldsa87",
                    ANTFLY_RAFT_TLS_CA_FILE=str(ca if rolling else overlap),
                )
                self.control_ports = self.port_reservations.reserve_many(3)
                self.metadata_peer_ports = self.port_reservations.reserve_many(3)
                self.data_peer_ports = self.port_reservations.reserve_many(3)
                self.control_urls = [
                    f"https://localhost:{port}" for port in self.control_ports
                ]
                config = json.loads(self.config_path.read_text())
                config["metadata"]["orchestration_urls"] = dict(
                    enumerate(self.control_urls, start=1)
                )
                config["metadata"]["raft_urls"] = {
                    node: f"https://localhost:{port}"
                    for node, port in enumerate(self.metadata_peer_ports, start=1)
                }
                self.config_path.write_text(json.dumps(config), encoding="utf-8")

                self.routed_api_log = routed_api.enter_context(
                    _routed_api_proxy(
                        self,
                        haproxy,
                        tmp_path / "routed-api",
                        pem,
                        group,
                        reserved=True,
                    )
                )
                if rolling:
                    self.listeners = {}
                    for role, stack, ports, backends in (
                        (
                            "control",
                            control_proxy,
                            self.control_ports,
                            self.metadata_admin_ports,
                        ),
                        (
                            "metadata",
                            metadata_proxy,
                            self.metadata_peer_ports,
                            self.metadata_raft_ports,
                        ),
                        (
                            "data",
                            data_proxy,
                            self.data_peer_ports,
                            self.data_raft_ports,
                        ),
                    ):
                        for index, (port, backend) in enumerate(
                            zip(ports, backends, strict=True)
                        ):
                            slot = stack.enter_context(ExitStack())
                            log = slot.enter_context(
                                self.proxy(
                                    f"{role}-{index}",
                                    group,
                                    [port],
                                    [backend],
                                    reserved=True,
                                )
                            )
                            self.listeners[role, index] = slot, port, backend, log
                    return

                self.control_log = control_proxy.enter_context(
                    self.control("control", pem, reserved=True)
                )
                self.metadata_log = metadata_proxy.enter_context(
                    self.metadata_peers("metadata", group, reserved=True)
                )
                self.data_log = data_proxy.enter_context(
                    self.data_peers("data", group, reserved=True)
                )

            def _data_command(self, index):
                command = super()._data_command(index)
                # A gateway sticks to its first healthy read endpoint. Start
                # each on the listener it must exercise after rotation and
                # keep the full set of fallback voters for the outage probes.
                seeds = self.control_urls[index:] + self.control_urls[:index]
                positions = [
                    i + 1 for i, flag in enumerate(command) if flag == "--metadata-api"
                ]
                for at, url in zip(positions, seeds, strict=True):
                    command[at] = url
                return [
                    *command,
                    "--raft-advertise-url",
                    f"https://localhost:{self.data_peer_ports[index]}",
                    "--api-advertise-url",
                    f"https://localhost:{self.routed_api_ports[index]}",
                ]

            def proxy(
                self, name, tls_group, ports, backends, *, reserved, identity=pem
            ):
                def start_process(start):
                    if reserved:
                        return self.port_reservations.handoff_to(tuple(ports), start)
                    return start()

                return _raft_tls_proxy(
                    haproxy,
                    tmp_path / name,
                    identity,
                    tls_group,
                    list(zip(ports, backends, strict=True)),
                    start_process,
                    peer_log=True,
                )

            def control(self, name, identity, *, reserved=False):
                return self.proxy(
                    name,
                    group,
                    self.control_ports,
                    self.metadata_admin_ports,
                    reserved=reserved,
                    identity=identity,
                )

            def metadata_peers(self, name, tls_group, *, reserved=False, identity=pem):
                return self.proxy(
                    name,
                    tls_group,
                    self.metadata_peer_ports,
                    self.metadata_raft_ports,
                    reserved=reserved,
                    identity=identity,
                )

            def data_peers(self, name, tls_group, *, reserved=False, identity=pem):
                return self.proxy(
                    name,
                    tls_group,
                    self.data_peer_ports,
                    self.data_raft_ports,
                    reserved=reserved,
                    identity=identity,
                )

        def require_peer_traffic(log, route=peer_rpc, *, single=False):
            _require_peer_listeners(
                log, route, {"peer0~"} if single else {"peer0~", "peer1~", "peer2~"}
            )

        def require_rejected_listeners(log, reason):
            def rejected_all():
                return {
                    line.split()[2].split("/")[0]
                    for line in log.read_text().splitlines()
                    if reason in line
                } == {"peer0", "peer1", "peer2"}

            assert wait_until(rejected_all, timeout_s=20), log.read_text()[-2000:]

        def require_rejected_peer(log, request, reason, *, mutation=False):
            with ThreadPoolExecutor(max_workers=1) as workers:
                response = workers.submit(request)
                require_rejected_listeners(log, reason)
                try:
                    _assert_rejected_peer_response(response.result(), mutation=mutation)
                except requests.Timeout:
                    pass
            assert peer_rpc not in log.read_text(), log.read_text()

        mount, offline = peer_disk
        cluster = TlsCluster(
            binary,
            backend=engine,
            protect_primary=True,
            root_parent=mount,
            auth_enabled=bool(mount),
            shared_bootstrap_admin=bool(mount),
            protect_quepaxa_replica=bool(mount) and engine == "quepaxa",
            protect_raft_transfer=bool(mount) and engine == "raft",
            protect_raft_wal=bool(mount) and engine == "raft",
        )
        success = False
        try:
            api.auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
            table = "pq_rotation"
            _create_cluster_table_when_admitted(cluster, api, table, {"num_shards": 1})
            initial_topology = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            )
            assert initial_topology, cluster.debug_logs()
            _assert_statement_peer_tls(cluster, initial_topology)
            _seed_cluster_docs_when_writable(
                cluster, api, table, {"before": {"phase": "before"}}
            )
            _assert_sql_forwarding(cluster, api, cluster.routed_api_log)
            # Gateways negotiate capabilities with every voter. Topology
            # discovery stops at the first suitable coordinator, so its
            # traffic alone cannot witness all three control listeners.
            capabilities = '"GET /metadata/v1/capabilities '
            catalog_read = '"GET /metadata/v1/head '
            # A Raft gateway discovers every member, then directs subsequent
            # catalog reads to the leader. A QuePaxa gateway can read a
            # certified cut from each member independently.
            status = '"GET /metadata/v1/status '
            # A freshly restarted data voter may fetch a complete routing
            # snapshot instead of validating an existing cut with /head.
            routing_reads = (
                catalog_read,
                '"GET /metadata/v1/catalog/routing-snapshot ',
                '"POST /internal/v2/catalog/table-routing-snapshot ',
                '"POST /internal/v2/catalog/linearizable-table-routing-snapshot ',
            )
            discovery = capabilities if engine == "raft" else catalog_read
            replacement_reads = (
                (capabilities, status, *routing_reads)
                if engine == "raft"
                else routing_reads
            )
            if rolling:
                controls = []
                for (role, _), (_, _, _, log) in cluster.listeners.items():
                    if role == "control":
                        controls.append(log)
                    else:
                        require_peer_traffic(log, peer_rpc, single=True)
                assert len(controls) == 3
            else:
                controls = [cluster.control_log]
                require_peer_traffic(cluster.metadata_log)
                require_peer_traffic(cluster.data_log)
            for log in controls:
                require_peer_traffic(log, capabilities, single=rolling)
                require_peer_traffic(log, discovery, single=rolling)
            assert _observed_peer_route(controls, catalog_read), (
                "no authenticated catalog version read"
            )
            assert _observed_peer_route(
                controls, '"GET /metadata/v1/runtime-topology '
            ), "no authenticated topology discovery"

            def exercise_peers(name, offered_group, reason, phase, *, identity=pem):
                # The admin snapshot endpoint can serve local Raft state. Prove
                # a read needs healthy peers on the very endpoint under test.
                reader = 0
                if engine == "raft":
                    leader = cluster.metadata_stable_leader_id(timeout_s=30)
                    assert leader is not None, cluster.debug_logs()
                    reader = leader - 1

                def quorum_read():
                    return requests.post(
                        cluster.metadata_admin_urls[reader]
                        + "/internal/v1/catalog/linearizable-snapshot",
                        json={},
                        headers=harness.internal_service_headers(),
                        timeout=6,
                    )

                assert wait_until(
                    lambda: quorum_read().status_code == 200, timeout_s=30
                ), cluster.debug_logs()
                metadata_proxy.close()
                with cluster.metadata_peers(
                    "metadata-" + name, offered_group, identity=identity
                ) as rejected:
                    require_rejected_peer(rejected, quorum_read, reason)
                recovered = metadata_proxy.enter_context(
                    cluster.metadata_peers("metadata-" + phase, group, identity=new_pem)
                )
                assert wait_until(cluster.all_data_nodes_registered, timeout_s=45), (
                    cluster.debug_logs()
                )
                require_peer_traffic(recovered)

                data_proxy.close()
                with cluster.data_peers(
                    "data-" + name, offered_group, identity=identity
                ) as rejected:
                    require_rejected_peer(
                        rejected,
                        lambda: api.post(
                            f"{cluster.data_api_urls[0]}/tables/{table}/batch",
                            json={
                                "inserts": {name: {"phase": "blocked"}},
                                "sync_level": "write",
                            },
                            timeout=10,
                        ),
                        reason,
                        mutation=True,
                    )
                    # The quorum is still disconnected. Check every voter
                    # locally, including a known row to distinguish an absent
                    # marker from an unavailable table. A pending Raft entry
                    # could still be chosen once the listeners are restored.
                    _assert_group_local_rows(
                        cluster,
                        initial_topology,
                        {"before": witnessed["before"], name: None},
                    )
                recovered = data_proxy.enter_context(
                    cluster.data_peers("data-" + phase, group, identity=new_pem)
                )
                write_marker(phase)
                require_peer_traffic(recovered)

                # Do not introduce another outage until every voter has applied
                # the writes and every public route serves them again.
                check_rows(phase)
                return recovered

            def check_rows(transition):
                topology = wait_until(
                    lambda: cluster.fully_replicated_topology(table, shard_count=1),
                    timeout_s=45,
                )
                assert topology, cluster.debug_logs()
                _assert_group_local_rows(cluster, topology, witnessed)
                for base in cluster.data_api_urls:
                    for key, expected in witnessed.items():
                        _require_routed_marker(
                            cluster, api, base, table, key, expected, transition
                        )

            witnessed = {"before": {"phase": "before"}}

            def write_marker(phase, *, offline_data=(), offline_metadata=None):
                # A TLS proxy can continue accepting requests for a stopped
                # leader. Its 503 cannot prove whether a POST was delivered.
                # Read the last marker through the same gateway before each
                # unkeyed write, including after a listener is restarted.
                gateway = next(
                    base
                    for index, base in enumerate(cluster.data_api_urls)
                    if index not in offline_data
                )
                offline = {
                    "offline_data": offline_data,
                    "offline_metadata": offline_metadata,
                }
                marker = next(reversed(witnessed))
                _require_routed_marker(
                    cluster,
                    api,
                    gateway,
                    table,
                    marker,
                    witnessed[marker],
                    phase,
                    **offline,
                )
                batch = {phase: {"phase": phase}}
                _batch_cluster_docs_when_writable(
                    cluster, api, table, inserts=batch, api_url=gateway, **offline
                )
                witnessed.update(batch)

            def roll_trust(bundle, stage):
                cluster.process_env["ANTFLY_RAFT_TLS_CA_FILE"] = str(bundle)
                for metadata in (True, False):
                    role = "catalog" if metadata else "data"
                    procs = cluster.metadata_procs if metadata else cluster.data_procs
                    for index, proc in enumerate(procs):
                        proc.kill()
                        proc.wait(timeout=10)
                        phase = f"{stage}-{role}-{index}"
                        write_marker(
                            phase,
                            offline_data=() if metadata else (index,),
                            offline_metadata=index if metadata else None,
                        )
                        cluster.restart_crashed_node(metadata=metadata, index=index)
                        topology = wait_until(
                            lambda: cluster.fully_replicated_topology(
                                table, shard_count=1
                            ),
                            timeout_s=45,
                        )
                        assert topology, cluster.debug_logs()
                        # A routed public read could succeed via another voter.
                        # Require the rejoining store to apply its missed write.
                        _assert_group_local_rows(cluster, topology, witnessed)

            if rolling:
                roll_trust(overlap, "expand")
            # Both roots are now trusted. Replace the advertised API certificates
            # before any server drops the original root.
            routed_api.close()
            current_api = routed_api.enter_context(
                _routed_api_proxy(
                    cluster,
                    haproxy,
                    tmp_path / "routed-api-current",
                    new_pem,
                    group,
                    reserved=False,
                )
            )
            if rolling:
                # Rotate just one listener at a time. Leave both other
                # routes in that tier serving their current certificate.
                for (role, index), (
                    slot,
                    port,
                    backend,
                    _,
                ) in cluster.listeners.items():
                    slot.close()
                    phase = f"listener-{role}-{index}"
                    log = slot.enter_context(
                        cluster.proxy(
                            phase,
                            group,
                            [port],
                            [backend],
                            reserved=False,
                            identity=new_pem,
                        )
                    )
                    if role == "control":
                        # Reopen the gateway seeded with this listener so
                        # a cached connection cannot satisfy the probe.
                        voter = cluster.data_procs[index]
                        voter.kill()
                        voter.wait(timeout=10)
                        cluster.restart_crashed_node(metadata=False, index=index)
                    write_marker(phase)
                    if role == "control":
                        _require_routed_marker(
                            cluster,
                            api,
                            cluster.data_api_urls[index],
                            table,
                            phase,
                            witnessed[phase],
                            phase,
                        )
                    require_peer_traffic(
                        log,
                        replacement_reads if role == "control" else peer_rpc,
                        single=True,
                    )
                roll_trust(new_ca, "contract")
            else:
                exercise_peers("classical", "X25519", "no suitable key share", "after")
                exercise_peers(
                    "smaller-hybrid",
                    "X25519MLKEM768",
                    "no suitable key share",
                    "after-smaller-hybrid",
                )
                # Isolate peer authentication from the key exchange and trust
                # bundle. This RSA leaf uses the same trusted ML-DSA-87 CA,
                # DNS name and hybrid group as the original listeners.
                classical = tmp_path / "classical-leaf"
                classical.mkdir()
                _, cert, classical_pem = _tls_certificate(
                    classical, openssl, "rsa:2048", authority=tmp_path
                )
                subprocess.run(
                    [
                        openssl,
                        "verify",
                        "-CAfile",
                        ca,
                        "-verify_hostname",
                        "localhost",
                        cert,
                    ],
                    check=True,
                    capture_output=True,
                    timeout=10,
                )
                exercise_peers(
                    "classical-leaf",
                    group,
                    "no suitable signature algorithm",
                    "after-leaf",
                    identity=classical_pem,
                )
                control_proxy.close()
                rotated_control = control_proxy.enter_context(
                    cluster.control("control-rotated", new_pem)
                )
                cluster.process_env["ANTFLY_RAFT_TLS_CA_FILE"] = str(new_ca)
                for metadata in (False, True):
                    processes = (
                        cluster.metadata_procs if metadata else cluster.data_procs
                    )
                    for proc in processes:
                        proc.kill()
                    for proc in processes:
                        proc.wait(timeout=10)
                for metadata in (True, False):
                    cluster.restart_crashed_nodes(metadata=metadata, indices=range(3))
                assert wait_until(cluster.all_data_nodes_registered, timeout_s=45), (
                    cluster.debug_logs()
                )

            # Retired listeners still offer the required ML-KEM group and
            # ML-DSA-87 leaf. Only the issuer has fallen out of trust.
            if not rolling:
                require_peer_traffic(rotated_control, catalog_read)
            control_proxy.close()
            offsets = [path.stat().st_size for path in cluster.data_log_paths]
            with cluster.control("control-retired", pem) as rejected:
                require_rejected_listeners(rejected, "SSL handshake failure")
                # A failed metadata authentication can end a data process's
                # control loop. Require the precise cause before cold recovery.
                for proc, path, offset in zip(
                    cluster.data_procs, cluster.data_log_paths, offsets, strict=True
                ):

                    def since_switch(path=path, offset=offset):
                        with path.open("rb") as log:
                            log.seek(offset)
                            return log.read()

                    assert wait_until(
                        lambda since_switch=since_switch: (
                            b"TlsCertificateNotVerified" in since_switch()
                        ),
                        timeout_s=15,
                    ), cluster.debug_logs()
                    proc.kill()
                    status = proc.wait(timeout=10)
                    if status != -signal.SIGKILL:
                        assert status == 1 and (
                            b"data server round failed err=TlsCertificateNotVerified"
                            in since_switch()
                        ), cluster.debug_logs()
            assert " HTTP/" not in rejected.read_text()
            current_control = control_proxy.enter_context(
                cluster.control("control-current", new_pem)
            )
            cluster.restart_crashed_nodes(metadata=False, indices=range(3))
            require_peer_traffic(current_control, discovery)
            assert wait_until(
                lambda: any(
                    _strict_peer_requests(current_control.read_text(), catalog_read)
                ),
                timeout_s=15,
            ), "no authenticated catalog version read after rotation"
            active_data = exercise_peers(
                "retired", group, "SSL handshake failure", "rotated"
            )
            _assert_sql_forwarding(cluster, api, current_api)
            if offline:
                _remount_peer_cluster(
                    cluster, offline, api, table, witnessed, 1, request, active_data
                )
            success = True
        finally:
            cluster.stop(test_failed=not success)


@contextmanager
def _local_tls_process(haproxy, config, env, log, ports, *, previous=None):
    command = [haproxy, "-db", "-f", str(config)]
    if previous is not None:
        assert previous.poll() is None
        command.extend(["-sf", str(previous.pid)])
    with (
        log.open("w") as output,
        subprocess.Popen(
            command,
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
        ) as process,
    ):
        try:
            for port in ports:
                assert harness.wait_for_listener(f"tcp://127.0.0.1:{port}"), (
                    log.read_text()
                )
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()


def _require_relay_sessions(log, start, *, accepted):
    # Each HAProxy process has its own log. Count only fresh connections,
    # requiring both TLS legs from the very same session on each channel.
    def observed():
        with log.open("rb") as stream:
            stream.seek(start)
            rows = stream.read().decode().splitlines()
        channels = {}
        for line in rows:
            fields = line.split()
            if len(fields) != 13 or fields[0] != "relay":
                continue
            (
                _,
                frontend,
                channel,
                tls,
                group,
                upstream_tls,
                upstream_group,
                sent,
                termination,
                cipher,
                upstream_cipher,
                alpn,
                upstream_alpn,
            ) = fields
            if (
                channel not in ("api", "pgwire")
                or frontend != channel + "~"
                or tls != "TLSv1.3"
            ):
                continue
            assert (
                group.upper() == "SECP384R1MLKEM1024"
                and cipher == "TLS_AES_256_GCM_SHA384"
            ), line
            expected_alpn = "postgresql" if channel == "pgwire" else "http/1.1"
            assert alpn == expected_alpn, line
            if accepted:
                if int(sent) == 0:
                    continue
                assert (
                    upstream_tls == tls
                    and upstream_group.upper() == group.upper()
                    and upstream_cipher == cipher
                    and upstream_alpn == expected_alpn
                ), line
            else:
                # A client disconnect or an empty application response is
                # insufficient evidence of a rejected upstream connection.
                assert sent == "0" and termination == "SC", line
            channels.setdefault(channel, line)
        return channels if channels.keys() == {"api", "pgwire"} else None

    sessions = wait_until(observed, timeout_s=4, interval_s=0.1)
    assert sessions, log.read_text()
    return sessions


def _check_relay_minimums(openssl, ca, api, pg, scenario, record):
    for channel, port, protocol in (
        ("api", api, "http/1.1"),
        ("pgwire", pg, "postgresql"),
    ):
        for control, group, signature in (
            ("classical-group", "X25519", None),
            ("weaker-group", "X25519MLKEM768", None),
            ("classical-signature", "SecP384r1MLKEM1024", "rsa_pss_rsae_sha256"),
        ):
            rejected = _tls_handshake(
                openssl, ca, port, protocol, group, sigalgs=signature
            )
            assert rejected.returncode != 0
            assert "handshake failure" in rejected.stderr, rejected.stderr
            # These probes fail at the edge before any upstream exists.
            if record is not None:
                record(
                    f"relay_frontend.{scenario}.{channel}.{control}",
                    "handshake failure",
                )


def _check_relay_clients(binary, psql, client, pg_env, ca, accepted, log):
    start = log.stat().st_size
    for command, env in (
        (
            [binary, "sql", "--statement", "SELECT 4242"],
            {**client, "ANTFLY_TLS_CA_FILE": str(ca)},
        ),
        (
            [psql, "-XAtw", "-v", "ON_ERROR_STOP=1", "-c", "SELECT 4242"],
            {**pg_env, "PGSSLROOTCERT": str(ca)},
        ),
    ):
        result = subprocess.run(
            command, env=env, capture_output=True, text=True, timeout=40
        )
        assert (result.returncode == 0) == accepted, (
            log.name,
            result.stderr,
            log.read_text(),
        )
        assert ("4242" in result.stdout) == accepted
    _go_tls_probe(
        urlparse(client["ANTFLY_URL"]).port,
        ca,
        "SecP384r1MLKEM1024",
        "ML-DSA-87",
        accepted,
    )
    return start


@contextmanager
def _held_pg_session(psql, env):
    with subprocess.Popen(
        [psql, "-XAtw", "-v", "ON_ERROR_STOP=1"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=env,
        text=True,
    ) as process:

        def query():
            process.stdin.write("SELECT 4242;\n")
            process.stdin.flush()
            assert select.select([process.stdout], [], [], 10)[0]
            assert process.stdout.readline().strip() == "4242"

        try:
            yield query
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                raise


@pytest.mark.e2e_resource("antfly_process")
def test_strict_tls_relay_verifies_both_http_and_pgwire_hops(tmp_path, record_property):
    _strict_tls_relay(tmp_path, record_property, clustered=False)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_CLUSTER_RELAY") != "1",
    reason="set ANTFLY_E2E_CLUSTER_RELAY=1 to run the six-process relay drill",
)
def test_clustered_strict_tls_relay_verifies_both_http_and_pgwire_hops(
    tmp_path, record_property
):
    _strict_tls_relay(tmp_path, record_property, clustered=True)


def _strict_tls_relay(tmp_path, record_property, *, clustered):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    psql = os.environ.get("ANTFLY_PSQL") or shutil.which("psql")
    if not all((haproxy, openssl, psql)):
        pytest.skip("Requires HAProxy, OpenSSL 3.5+ and PostgreSQL 17+ psql")
    group = "SecP384r1MLKEM1024"
    _require_tls_support(openssl, group, True)
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")
    configs = Path(__file__).resolve().parents[3] / "devops/haproxy"
    edge_ca, _, edge_pem = _tls_certificate(tmp_path, openssl, "ML-DSA-87")
    upstream = tmp_path / "upstream"
    upstream.mkdir()
    ca, _, pem = _tls_certificate(
        upstream, openssl, "ML-DSA-87", issuer="Antfly sidecar CA"
    )
    successor = tmp_path / "successor"
    successor.mkdir()
    new_ca, _, new_pem = _tls_certificate(
        successor, openssl, "ML-DSA-87", issuer="Antfly successor sidecar CA"
    )
    overlap = tmp_path / "overlap.pem"
    overlap.write_bytes(ca.read_bytes() + b"\n" + new_ca.read_bytes())
    # The shipping sidecar refuses classical groups. Give the negative
    # fixture a single classical group without changing the relay policy.
    sidecar = configs / "antfly-pq.cfg"
    classical = tmp_path / "classical.cfg"
    groups = 'ssl-default-bind-curves "$ANTFLY_PQ_TLS_GROUP"'
    template = sidecar.read_text()
    assert template.count(groups) == 1
    classical.write_text(template.replace(groups, "ssl-default-bind-curves P-384"))
    pg_config = tmp_path / "psql.cnf"
    pg_config.write_text(
        "openssl_conf = init\n[init]\nssl_conf = conf\n[conf]\nsystem_default = tls\n"
        f"[tls]\nGroups = {group}\nSignatureAlgorithms = mldsa87\n"
    )
    if clustered:
        server = PgwireBackupCluster(
            binary,
            {"bind_host": "127.0.0.1"},
            backend="raft",
            root_parent=tmp_path,
            shared_bootstrap_admin=True,
            protect_primary=True,
            protect_raft_transfer=True,
            protect_raft_wal=True,
        )
    else:
        server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    client_binary = os.environ.get("ANTFLY_TLS_CLIENT_BIN", binary)
    success = False
    try:
        # The sidecar forwards both protocols to one loopback process.
        # Only the two TLS legs in the relay log are measured.
        api_port = server.data_ports[0] if clustered else server.port
        pg_port = server.pgwire_ports[0] if clustered else server.pgwire_port
        record_frontend = record_property if clustered else None
        # Keep the client-facing chain fixed. Exercise both leaves during
        # overlap, then change only upstream trust for the retired-leaf probe.
        for case, upstream_pem, trust, accepted in (
            ("valid", pem, ca, True),
            ("mutual", pem, ca, True),
            ("overlap-old", pem, overlap, True),
            ("overlap-new", new_pem, overlap, True),
            ("successor-only", new_pem, new_ca, True),
            ("retired-issuer", pem, new_ca, False),
            ("wrong-host", pem, ca, False),
            ("wrong-ca", pem, edge_ca, False),
            ("weaker-group", pem, ca, False),
            ("classical-group", pem, ca, False),
            ("classical-signature", pem, ca, False),
        ):
            with harness.LoopbackPortReservations("127.0.0.1") as ports:
                api, pg, api_up, pg_up = ports.reserve_many(4)
            if case == "classical-signature":
                rsa = tmp_path / "rsa"
                rsa.mkdir()
                trust, _, upstream_pem = _tls_certificate(
                    rsa, openssl, "rsa:2048", authority=upstream
                )
            upstream_env = {
                **os.environ,
                "ANTFLY_PQ_API_BIND": f"127.0.0.1:{api_up}",
                "ANTFLY_PQ_PGWIRE_BIND": f"127.0.0.1:{pg_up}",
                "ANTFLY_PQ_CERT_PEM": str(upstream_pem),
                "ANTFLY_PQ_API_BACKEND_PORT": str(api_port),
                "ANTFLY_PQ_PGWIRE_BACKEND_PORT": str(pg_port),
                "ANTFLY_PQ_TLS_GROUP": "X25519MLKEM768"
                if case == "weaker-group"
                else group,
            }
            edge_env = {
                **os.environ,
                "ANTFLY_PQ_API_BIND": f"127.0.0.1:{api}",
                "ANTFLY_PQ_PGWIRE_BIND": f"127.0.0.1:{pg}",
                "ANTFLY_PQ_CERT_PEM": str(edge_pem),
                "ANTFLY_PQ_API_UPSTREAM": f"127.0.0.1:{api_up}",
                "ANTFLY_PQ_PGWIRE_UPSTREAM": f"127.0.0.1:{pg_up}",
                "ANTFLY_PQ_UPSTREAM_NAME": "wrong.invalid"
                if case == "wrong-host"
                else "localhost",
                "ANTFLY_PQ_UPSTREAM_CA": str(trust),
            }
            upstream_env.pop("ANTFLY_PQ_CLIENT_CA", None)
            edge_env.pop("ANTFLY_PQ_UPSTREAM_CLIENT_PEM", None)
            if case == "mutual":
                identity = tmp_path / "relay-client"
                identity.mkdir()
                client_ca, _, client_pem = _tls_certificate(
                    identity, openssl, "ML-DSA-87", issuer="Antfly relay client CA"
                )
                classical_client = tmp_path / "classical-client"
                classical_client.mkdir()
                _, _, rsa_client = _tls_certificate(
                    classical_client, openssl, "rsa:2048", authority=identity
                )
                foreign = tmp_path / "foreign-client"
                foreign.mkdir()
                # Same issuer name and algorithm, independent trust root.
                _, _, foreign_pem = _tls_certificate(
                    foreign, openssl, "ML-DSA-87", issuer="Antfly relay client CA"
                )
                upstream_env["ANTFLY_PQ_CLIENT_CA"] = str(client_ca)
                edge_env["ANTFLY_PQ_UPSTREAM_CLIENT_PEM"] = str(client_pem)
            if case == "valid":
                invalid = subprocess.run(
                    [haproxy, "-c", "-f", configs / "antfly-pq-relay.cfg"],
                    env={**edge_env, "ANTFLY_PQ_UPSTREAM_NAME": ""},
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                assert invalid.returncode != 0
                assert "ANTFLY_PQ_UPSTREAM_NAME is required" in invalid.stderr
            log = tmp_path / f"{case}.log"
            client = {
                **os.environ,
                "ANTFLY_URL": f"https://localhost:{api}",
                "ANTFLY_TLS_KEY_EXCHANGE": "require_mlkem1024_mldsa87",
                "ANTFLY_TLS_CA_FILE": str(edge_ca),
                "ANTFLY_USERNAME": "admin",
                "ANTFLY_PASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD,
                "ANTFLY_AGENT_MODE": "1",
            }
            client.pop("ANTFLY_TOKEN", None)
            pg_env = {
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
                "PGSSLROOTCERT": str(edge_ca),
                "PGGSSENCMODE": "disable",
                "OPENSSL_CONF": str(pg_config),
            }
            with (
                _local_tls_process(
                    haproxy,
                    classical if case == "classical-group" else sidecar,
                    upstream_env,
                    tmp_path / f"{case}-upstream.log",
                    (api_up, pg_up),
                ),
                _local_tls_process(
                    haproxy, configs / "antfly-pq-relay.cfg", edge_env, log, (api, pg)
                ) as relay,
            ):

                def check(scenario, trust_bundle, session_log, allow=True):
                    start = _check_relay_clients(
                        client_binary,
                        psql,
                        client,
                        pg_env,
                        trust_bundle,
                        allow,
                        session_log,
                    )
                    sessions = _require_relay_sessions(
                        session_log, start, accepted=allow
                    )
                    for channel, line in sessions.items():
                        record_property(f"relay_session.{scenario}.{channel}", line)

                check(case, edge_ca, log, accepted)
                if case == "mutual":
                    # A TLS 1.3 client can finish checking the server
                    # before receiving the server's client-auth alert.
                    for port, protocol in ((api_up, "http/1.1"), (pg_up, "postgresql")):
                        for credential, alert in (
                            (None, "alert certificate required"),
                            (rsa_client, "alert certificate required"),
                            (foreign_pem, "alert unknown ca"),
                        ):
                            rejected = _tls_handshake(
                                openssl,
                                ca,
                                port,
                                protocol,
                                group,
                                request="GET / HTTP/1.0\r\n\r\n",
                                client_pem=credential,
                            )
                            assert "Verification: OK" in rejected.stderr, (
                                rejected.stderr
                            )
                            assert alert in rejected.stderr.lower(), rejected.stderr
                            assert rejected.returncode and not rejected.stdout

                if case == "valid":
                    _check_relay_minimums(
                        openssl, edge_ca, api, pg, "valid", record_frontend
                    )
                    rotation = tmp_path / "edge-rotation"
                    rotation.mkdir()
                    next_ca, _, next_pem = _tls_certificate(
                        rotation,
                        openssl,
                        "ML-DSA-87",
                        issuer="Antfly successor edge CA",
                    )
                    both = rotation / "both.pem"
                    both.write_bytes(
                        edge_ca.read_bytes() + b"\n" + next_ca.read_bytes()
                    )
                    check("edge-overlap-old", both, log)
                    _check_relay_clients(
                        client_binary, psql, client, pg_env, next_ca, False, log
                    )
                    with ExitStack() as active:
                        with _held_pg_session(psql, pg_env) as query:
                            query()
                            new_log = rotation / "successor.log"
                            replacement = active.enter_context(
                                _local_tls_process(
                                    haproxy,
                                    configs / "antfly-pq-relay.cfg",
                                    {**edge_env, "ANTFLY_PQ_CERT_PEM": str(next_pem)},
                                    new_log,
                                    (api, pg),
                                    previous=relay,
                                )
                            )

                            # A TCP connect alone may still reach the original
                            # listener. Require a verified successor handshake.
                            def switched():
                                assert replacement.poll() is None, new_log.read_text()
                                return (
                                    subprocess.run(
                                        [
                                            openssl,
                                            "s_client",
                                            "-connect",
                                            f"127.0.0.1:{api}",
                                            "-alpn",
                                            "http/1.1",
                                            "-groups",
                                            group,
                                            "-tls1_3",
                                            "-verify_return_error",
                                            "-verify_hostname",
                                            "localhost",
                                            "-CAfile",
                                            str(next_ca),
                                        ],
                                        input=b"",
                                        capture_output=True,
                                        timeout=5,
                                    ).returncode
                                    == 0
                                )

                            assert wait_until(switched, timeout_s=10, interval_s=0.1), (
                                new_log.read_text()
                            )
                            check("edge-overlap-new", both, new_log)
                            check("edge-successor-only", next_ca, new_log)
                            _check_relay_clients(
                                client_binary,
                                psql,
                                client,
                                pg_env,
                                edge_ca,
                                False,
                                new_log,
                            )
                            _check_relay_minimums(
                                openssl,
                                next_ca,
                                api,
                                pg,
                                "edge-successor-only",
                                record_frontend,
                            )
                            assert relay.poll() is None
                            query()
                        assert relay.wait(timeout=10) == 0
                        check("edge-drained", next_ca, new_log)
        if clustered:
            assert len(server.metadata_procs) == len(server.data_procs) == 3
            assert wait_until(server.all_data_nodes_registered, timeout_s=10), (
                server.debug_logs()
            )
            record_property("relay_cluster", "raft-3x3")
        success = True
    finally:
        server.stop(test_failed=not success)
