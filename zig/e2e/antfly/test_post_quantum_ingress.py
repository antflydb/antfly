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
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import urlparse

import pytest
import requests

import conftest as harness
from helpers import wait_until
from recovery_files import assert_no_cleartext, embedded_markers
from test_backup_restore import (
    LiveReplicaOwners,
    ThreeByThreeBackupCluster,
    _assert_group_local_rows,
    _batch_cluster_docs_when_writable,
    _create_cluster_table_when_admitted,
    _lookup_doc_from_url,
    _metadata_quorum_leader_id,
    _seed_cluster_docs_when_writable,
    _verify_directory_key,
)


def _tls_handshake(openssl, ca_cert, port, protocol, group, request="", sigalgs=None):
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
            keyring = tmp_path / "agent-keyring.json"
            keyring.touch(mode=0o600)
            keyring.write_text(
                json.dumps(
                    {
                        "active": "agent",
                        "keys": [{"id": "agent", "key": secrets.token_hex(32)}],
                    }
                )
            )
            agent_incarnation = secrets.token_hex(16)
            env.update(
                ANTFLY_QUEPAXA_PEER_KEY=secrets.token_hex(32),
                ANTFLY_QUEPAXA_WAL_KEYRING=str(keyring),
                ANTFLY_QUEPAXA_METADATA_KEYRING=str(keyring),
            )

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

        def quorum(remaining):
            statuses = []
            for i in remaining:
                response = requests.get(
                    admin_urls[i] + "/metadata/v1/status", timeout=1
                )
                response.raise_for_status()
                statuses.append(response.json())
            return _metadata_quorum_leader_id(statuses, cluster_size=len(node_ids))

        def wait_for_quorum(remaining):
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if leader := quorum(remaining):
                    return leader
                assert all(processes[i].poll() is None for i in remaining)
                time.sleep(0.1)
            return None

        with proxy("X25519", reserved=True) as rejected:
            for i in node_ids:
                node = tmp_path / str(i)
                node.mkdir()
                log = stack.enter_context((node / "metadata.log").open("w"))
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
                        "mode": "provision",
                    }
                    if i == 2:
                        profile["claim_from_generation"] = 0
                    profile_path = node / "agents.json"
                    profile_path.write_text(json.dumps(profile))
                    command += ["--quepaxa-agents", str(profile_path)]
                processes[i] = ports.handoff_to(
                    (raft_ports[i], admin_ports[i], health_ports[i]),
                    lambda: subprocess.Popen(
                        command, cwd=node, env=env, stdout=log, stderr=subprocess.STDOUT
                    ),
                )
                stack.callback(stop, processes[i])
            for i in node_ids:
                assert harness.wait_for_server(
                    admin_urls[i],
                    path="/metadata/v1/status",
                    processes=[("metadata", processes[i])],
                ), (tmp_path / str(i) / "metadata.log").read_text()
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
                assert wait_for_quorum(survivors) in survivors, accepted.read_text()
                peer_trace_start = len(accepted.read_text())
                for i in survivors:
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
                # Inventory the stopped disks. Verify independently derived
                # owners against both the manifest and the packaged CLI.
                for i in survivors:
                    stop(processes[i])
                collector = [
                    sys.executable,
                    Path(__file__).resolve().parents[3]
                    / "scripts/collect_quepaxa_catalog_inventory.py",
                    "--incarnation",
                    agent_incarnation,
                    "--agent-group",
                    "901",
                    "--members",
                    *map(str, node_ids),
                ]
                for i in node_ids:
                    collector.extend(
                        [
                            "--voter",
                            str(i),
                            tmp_path / str(i) / "replicas.quepaxa-agents",
                            "agent",
                            "agent",
                        ]
                    )
                manifest = json.loads(subprocess.check_output(collector, timeout=30))
                copies = manifest["copies"]
                paths = {row["ref"]: Path(row["path"]) for row in copies}
                owners = {row["ref"]: row["owner"] for row in copies}
                by_path = {Path(row["path"]): row for row in copies}
                assert len(paths) == len(by_path) == len(copies) == 6
                roster = LiveReplicaOwners()
                roster.index_scope("agents", paths, tmp_path, owners)
                application = int.from_bytes(b"AFMJOBS4", "big")
                owner_scope = agent_incarnation.encode("ascii").hex()
                store_ids = set()
                for i in node_ids:
                    root = tmp_path / str(i) / "replicas.quepaxa-agents"
                    assert_no_cleartext(root, embedded_markers(query.encode()))
                    stores = {}
                    for directory, purpose in (
                        ("wal", "quepaxa-wal"),
                        ("metadata/metadata-apply-store", "quepaxa-metadata"),
                    ):
                        owner = f"{purpose}/{owner_scope}/{application}/901/1/{i}"
                        row = by_path[root / directory / "directory.key"]
                        assert row["owner"] == owner
                        envelope = _verify_directory_key(
                            binary, root / directory, owner, keyring, "agent"
                        )
                        assert row["sha256"] == envelope["sha256"]
                        stores[row["ref"]] = envelope["wrapping_key_id"]
                        store_ids.add(envelope["store_id"])
                    member = dict(
                        cluster=agent_incarnation,
                        voter=str(i),
                        scope_id="agents",
                        stores=stores,
                    )
                    assert roster.bind_member(
                        member, paths, owners, tmp_path
                    ) == dict.fromkeys(stores, i)
                assert len(store_ids) == 6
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
                with requests.Session() as client:
                    for node_id in expected_nodes:
                        remaining = deadline - time.monotonic()
                        assert remaining > 0, (
                            f"metadata writes stalled at node {node_id}"
                        )
                        response = client.post(
                            admin_urls[leader] + "/internal/v1/nodes",
                            json={"node_id": node_id, "role": "data"},
                            headers=harness.internal_service_headers(),
                            timeout=min(8, remaining),
                        )
                        assert response.status_code == 202, (node_id, response.text)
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
    """Only count successful peer calls with the required negotiated parameters."""
    for line in trace.splitlines():
        if route not in line:
            continue
        fields = line.split()
        if len(fields) != 9 or not line.endswith('"'):
            continue
        source, listener, status, protocol, group, cipher = fields[:6]
        if not (
            len(status) == 3
            and status.isascii()
            and status.isdecimal()
            and status.startswith("2")
        ):
            continue
        assert protocol == "TLSv1.3", line
        assert group.upper() == "SECP384R1MLKEM1024", line
        assert cipher == "TLS_AES_256_GCM_SHA384", line
        yield source, listener


def test_peer_tls_trace_requires_negotiated_parameters():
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
        with pytest.raises(AssertionError):
            list(_strict_peer_requests(trace.replace(old, new), route))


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
    config.write_text(
        "global\n"
        "    log stdout format raw local0\n"
        "defaults\n"
        "    mode http\n"
        "    log global\n"
        "    option httplog\n"
        "    timeout connect 2s\n"
        "    timeout client 15s\n"
        "    timeout server 15s\n"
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


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "strict_metadata", [False, True], ids=["data-only", "full-cluster"]
)
def test_data_raft_requires_post_quantum_tls(tmp_path, monkeypatch, strict_metadata):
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
    monkeypatch.delenv("ANTFLY_RAFT_TLS_KEY_EXCHANGE", raising=False)
    monkeypatch.delenv("ANTFLY_RAFT_TLS_CA_FILE", raising=False)
    strict_env = [
        "/usr/bin/env",
        "ANTFLY_RAFT_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87",
        f"ANTFLY_RAFT_TLS_CA_FILE={ca}",
    ]

    with ExitStack() as resources, ExitStack() as data_proxy, requests.Session() as api:

        class TlsCluster(ThreeByThreeBackupCluster):
            def _write_config(self):
                super()._write_config()
                control_ports = self.port_reservations.reserve_many(3)
                self.meta_control_urls = [
                    f"https://localhost:{port}" for port in control_ports
                ]
                self.peer_ports = self.port_reservations.reserve_many(3)
                config = json.loads(self.config_path.read_text())
                proxy_ports = list(control_ports)
                backend_ports = list(self.metadata_admin_ports)
                if strict_metadata:
                    metadata_peer_ports = self.port_reservations.reserve_many(3)
                    config["metadata"]["raft_urls"] = {
                        peer: f"https://localhost:{port}"
                        for peer, port in enumerate(metadata_peer_ports, start=1)
                    }
                    proxy_ports.extend(metadata_peer_ports)
                    backend_ports.extend(self.metadata_raft_ports)
                config["metadata"]["orchestration_urls"] = dict(
                    enumerate(self.meta_control_urls, start=1)
                )
                self.data_config_path = self.root / "data-tls.json"
                self.data_config_path.write_text(json.dumps(config), encoding="utf-8")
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
                self.first_data_log = data_proxy.enter_context(
                    self.data_proxy("data-first", group, reserved=True)
                )

            def _metadata_command(self, node_id, *, recover=False):
                command = super()._metadata_command(node_id, recover=recover)
                if not strict_metadata:
                    return command
                command[command.index("--config") + 1] = str(self.data_config_path)
                return [*strict_env, *command]

            def _data_command(self, index):
                command = super()._data_command(index)
                command[command.index("--config") + 1] = str(self.data_config_path)
                for i, flag in enumerate(command):
                    if flag == "--metadata-api":
                        position = self.metadata_admin_urls.index(command[i + 1])
                        command[i + 1] = self.meta_control_urls[position]
                return [
                    *strict_env,
                    *command,
                    "--raft-advertise-url",
                    f"https://localhost:{self.peer_ports[index]}",
                ]

            def data_proxy(self, name, tls_group, *, reserved=False):
                def start_process(start):
                    if reserved:
                        return self.port_reservations.handoff_to(self.peer_ports, start)
                    return start()

                return _raft_tls_proxy(
                    haproxy,
                    tmp_path / name,
                    pem,
                    tls_group,
                    list(zip(self.peer_ports, self.data_raft_ports, strict=True)),
                    start_process,
                    peer_log=True,
                )

        cluster = TlsCluster(binary)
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
            assert wait_until(
                lambda: cluster.fully_replicated_topology(table), timeout_s=90
            )
            _seed_cluster_docs_when_writable(
                cluster, api, table, {key: {"phase": "before"}}
            )
            assert wait_until(
                lambda: reuses_raft_connection(cluster.first_data_log),
                timeout_s=10,
            ), cluster.first_data_log.read_text()
            if strict_metadata:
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
            cluster.restart_crashed_node(metadata=False, index=first - 4)
            assert wait_until(
                lambda: cluster.fully_replicated_topology(table), timeout_s=90
            )
            for base in cluster.data_api_urls:
                assert wait_until(
                    lambda: (
                        _lookup_doc_from_url(api, base, table, key, timeout_s=2)
                        == expected
                    ),
                    timeout_s=30,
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
def test_quepaxa_peers_require_post_quantum_tls(tmp_path, rolling):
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
        replacement, openssl, "ML-DSA-87", issuer="Antfly QuePaxa successor CA"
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
                for at, flag in enumerate(command):
                    if flag == "--metadata-api":
                        node = self.metadata_admin_urls.index(command[at + 1])
                        command[at + 1] = self.control_urls[node]
                return [
                    *command,
                    "--raft-advertise-url",
                    f"https://localhost:{self.data_peer_ports[index]}",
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

        def require_peer_traffic(log, route='"POST /quepaxa/v1/peer ', *, single=False):
            def served_all():
                listeners = {
                    listener
                    for _, listener in _strict_peer_requests(log.read_text(), route)
                }
                return listeners == (
                    {"peer0~"} if single else {"peer0~", "peer1~", "peer2~"}
                )

            assert wait_until(served_all, timeout_s=15), log.read_text()[-2000:]

        def require_rejected_listeners(log, reason):
            def rejected_all():
                return {
                    line.split()[2].split("/")[0]
                    for line in log.read_text().splitlines()
                    if reason in line
                } == {"peer0", "peer1", "peer2"}

            assert wait_until(rejected_all, timeout_s=20), log.read_text()[-2000:]

        def require_rejected_peer(log, request, reason):
            with ThreadPoolExecutor(max_workers=1) as workers:
                response = workers.submit(request)
                require_rejected_listeners(log, reason)
                try:
                    assert not response.result().ok
                except requests.Timeout:
                    pass
            assert '"POST /quepaxa/v1/peer ' not in log.read_text(), log.read_text()

        cluster = TlsCluster(binary, backend="quepaxa", protect_primary=True)
        success = False
        try:
            api.auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
            table = "pq_quepaxa"
            _create_cluster_table_when_admitted(cluster, api, table, {"num_shards": 1})
            assert wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            ), cluster.debug_logs()
            _seed_cluster_docs_when_writable(
                cluster, api, table, {"before": {"phase": "before"}}
            )
            # The active owner handles catalog updates. Every control
            # endpoint independently serves runtime topology discovery.
            discovery = '"GET /metadata/v1/runtime-topology '
            # Recovered nodes already have a topology. Use their continuing
            # catalog reads to witness every replacement control listener.
            catalog_read = '"GET /metadata/v1/head '
            peer_rpc = '"POST /quepaxa/v1/peer '
            if rolling:
                for (role, _), (_, _, _, log) in cluster.listeners.items():
                    require_peer_traffic(
                        log, discovery if role == "control" else peer_rpc, single=True
                    )
            else:
                require_peer_traffic(cluster.control_log, discovery)
                require_peer_traffic(cluster.metadata_log)
                require_peer_traffic(cluster.data_log)

            def exercise_peers(name, offered_group, reason, phase, *, identity=pem):
                metadata_proxy.close()
                with cluster.metadata_peers(
                    "metadata-" + name, offered_group, identity=identity
                ) as rejected:
                    require_rejected_peer(
                        rejected,
                        lambda: cluster.metadata_snapshot_response(
                            0, request_timeout_s=6
                        ),
                        reason,
                    )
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
                    )
                recovered = data_proxy.enter_context(
                    cluster.data_peers("data-" + phase, group, identity=new_pem)
                )
                batch = {phase: {"phase": phase}}
                _seed_cluster_docs_when_writable(cluster, api, table, batch)
                witnessed.update(batch)
                require_peer_traffic(recovered)

                # Do not introduce another outage until every voter has applied
                # the writes and every public route serves them again.
                check_rows(phase)

            def check_rows(transition):
                topology = wait_until(
                    lambda: cluster.fully_replicated_topology(table, shard_count=1),
                    timeout_s=45,
                )
                assert topology, cluster.debug_logs()
                _assert_group_local_rows(cluster, topology, witnessed)
                for base in cluster.data_api_urls:
                    for key, expected in witnessed.items():
                        observations = {}

                        def matches(
                            base=base,
                            key=key,
                            expected=expected,
                            observations=observations,
                        ):
                            cluster.assert_processes_alive()
                            try:
                                response = api.get(
                                    f"{base}/tables/{table}/documents/{key}",
                                    timeout=2,
                                )
                                if response.status_code == 200:
                                    if response.json() == expected:
                                        return True
                                    reason = "content mismatch"
                                else:
                                    reason = f"HTTP {response.status_code}"
                            except (requests.RequestException, ValueError) as exc:
                                reason = type(exc).__name__
                            observations[reason] = observations.get(reason, 0) + 1
                            return False

                        assert wait_until(matches, timeout_s=30), (
                            f"after {transition}, row {key!r} at {base}, "
                            f"observations={observations}\n{cluster.debug_logs()}"
                        )

            witnessed = {"before": {"phase": "before"}}

            def roll_trust(bundle, stage):
                cluster.process_env["ANTFLY_RAFT_TLS_CA_FILE"] = str(bundle)
                for metadata in (True, False):
                    role = "catalog" if metadata else "data"
                    procs = cluster.metadata_procs if metadata else cluster.data_procs
                    for index, proc in enumerate(procs):
                        proc.kill()
                        proc.wait(timeout=10)
                        phase = f"{stage}-{role}-{index}"
                        batch = {phase: {"phase": phase}}
                        _batch_cluster_docs_when_writable(
                            cluster,
                            api,
                            table,
                            inserts=batch,
                            offline_data=() if metadata else (index,),
                            offline_metadata=index if metadata else None,
                        )
                        witnessed.update(batch)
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
                    batch = {phase: {"phase": phase}}
                    _seed_cluster_docs_when_writable(cluster, api, table, batch)
                    witnessed.update(batch)
                    require_peer_traffic(
                        log,
                        catalog_read if role == "control" else peer_rpc,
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
            require_peer_traffic(current_control, catalog_read)
            exercise_peers("retired", group, "SSL handshake failure", "rotated")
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
        channels = set()
        for line in rows:
            fields = line.split()
            if len(fields) != 11 or fields[0] != "relay":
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
                _,
                cipher,
                upstream_cipher,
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
            if accepted:
                if int(sent) == 0:
                    continue
                assert (
                    upstream_tls == tls
                    and upstream_group.upper() == group.upper()
                    and upstream_cipher == cipher
                ), line
            else:
                assert sent == "0", line
            channels.add(channel)
        return channels == {"api", "pgwire"}

    assert wait_until(observed, timeout_s=4, interval_s=0.1), log.read_text()


def _check_relay_minimums(openssl, ca, api, pg):
    for port, protocol in ((api, "http/1.1"), (pg, "postgresql")):
        for group, signature in (
            ("X25519", None),
            ("X25519MLKEM768", None),
            ("SecP384r1MLKEM1024", "rsa_pss_rsae_sha256"),
        ):
            rejected = _tls_handshake(
                openssl, ca, port, protocol, group, sigalgs=signature
            )
            assert rejected.returncode != 0
            assert "handshake failure" in rejected.stderr, rejected.stderr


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
    if accepted:
        _require_relay_sessions(log, start, accepted=True)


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
def test_strict_tls_relay_verifies_both_http_and_pgwire_hops(tmp_path):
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
    server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    success = False
    try:
        # Keep the client-facing chain fixed. Exercise both leaves during
        # overlap, then change only upstream trust for the retired-leaf probe.
        for case, upstream_pem, trust, accepted in (
            ("valid", pem, ca, True),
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
                "ANTFLY_PQ_API_BACKEND_PORT": str(server.port),
                "ANTFLY_PQ_PGWIRE_BACKEND_PORT": str(server.pgwire_port),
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
                _check_relay_clients(
                    binary, psql, client, pg_env, edge_ca, accepted, log
                )

                if not accepted:
                    _require_relay_sessions(log, 0, accepted=False)
                if case == "valid":
                    _check_relay_minimums(openssl, edge_ca, api, pg)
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
                    _check_relay_clients(binary, psql, client, pg_env, both, True, log)
                    _check_relay_clients(
                        binary, psql, client, pg_env, next_ca, False, log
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
                            _check_relay_clients(
                                binary, psql, client, pg_env, both, True, new_log
                            )
                            _check_relay_clients(
                                binary, psql, client, pg_env, next_ca, True, new_log
                            )
                            _check_relay_clients(
                                binary, psql, client, pg_env, edge_ca, False, new_log
                            )
                            _check_relay_minimums(openssl, next_ca, api, pg)
                            assert relay.poll() is None
                            query()
                        assert relay.wait(timeout=10) == 0
                        _check_relay_clients(
                            binary, psql, client, pg_env, next_ca, True, new_log
                        )
        success = True
    finally:
        server.stop(test_failed=not success)
