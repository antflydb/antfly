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

"""Check Raft transfer, package upgrades and encrypted WAL rollback against a preserved binary."""

import hashlib
import http.client
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import requests

from conftest import (
    DEFAULT_ANTFLY_BIN,
    LoopbackPortReservations,
    StatefulAntflyServer,
    _data_command,
    internal_service_headers,
    resolve_binary_path,
)
from test_post_quantum_ingress import (
    _raft_tls_proxy,
    _require_tls_support,
    _tls_certificate,
)

ZIG_ROOT = Path(__file__).resolve().parents[2]

requires_pre_managed_server = pytest.mark.skipif(
    "ANTFLY_PRE_MANAGED_RAFT_BIN" not in os.environ,
    reason="set ANTFLY_PRE_MANAGED_RAFT_BIN to a preserved pre-managed data binary",
)


def wal_fingerprint(group):
    return {
        file.relative_to(group): hashlib.sha256(file.read_bytes()).hexdigest()
        for file in group.rglob("*")
        if file.is_file()
    }


@pytest.fixture(scope="module")
def managed_raft_driver():
    if binary := os.environ.get("ANTFLY_MANAGED_RAFT_TEST_BIN"):
        return resolve_binary_path(binary)
    subprocess.run(
        [
            sys.executable,
            "tools/run_bounded_zig_build.py",
            "--zig",
            "zig",
            "--",
            "build",
            "install-managed-raft-recovery-tests",
            "-Dstrip=true",
            "-j2",
        ],
        cwd=ZIG_ROOT,
        check=True,
        timeout=3600,
    )
    return str(ZIG_ROOT / "zig-out/bin/managed-raft-recovery-tests")


def record_traffic(cleanup, port, capture_json_path, deny=None, *, keep_alive=False):
    traffic = []

    class Recorder(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1" if keep_alive else "HTTP/1.0"

        def setup(self):
            super().setup()
            self.backend = http.client.HTTPConnection("127.0.0.1", port, timeout=10)

        def finish(self):
            try:
                super().finish()
            finally:
                self.backend.close()

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if deny is not None and deny(self.path, body):
                self.send_error(
                    503, "full catalog read disabled during scoped checkpoint"
                )
                return
            try:
                self.backend.request(
                    self.command,
                    self.path,
                    body=body,
                    headers={
                        k: v
                        for k, v in self.headers.items()
                        if k.lower() not in ("host", "connection")
                    },
                )
                response = self.backend.getresponse()
                payload = response.read()
                captured = json.loads(body) if self.path == capture_json_path else None
                traffic.append((self.command, self.path, response.status, captured))
                self.send_response(response.status)
                for name, value in response.getheaders():
                    if name.lower() in {
                        "connection",
                        "content-length",
                        "transfer-encoding",
                    } or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name):
                        continue
                    single_line = value.replace("\r", "").replace("\n", "")
                    if single_line == value:
                        self.send_header(name, single_line)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except ConnectionRefusedError:
                self.backend.close()
                self.send_error(503, "peer restarting")
            except (
                BrokenPipeError,
                ConnectionResetError,
                http.client.RemoteDisconnected,
            ):
                self.close_connection = True

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = forward

        def log_message(self, *args):
            pass

    recorder = ThreadingHTTPServer(("127.0.0.1", 0), Recorder)
    cleanup.callback(recorder.server_close)
    worker = threading.Thread(target=recorder.serve_forever, daemon=True)
    worker.start()
    cleanup.callback(worker.join)
    cleanup.callback(recorder.shutdown)
    return f"http://127.0.0.1:{recorder.server_port}", traffic


@pytest.mark.e2e_resource("antfly_process")
def test_managed_snapshot_upload_and_bootstrap_over_post_quantum_tls(request, tmp_path):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    if not haproxy or not openssl:
        pytest.skip("Requires HAProxy and OpenSSL with ML-KEM-1024 and ML-DSA-87")
    group = "SecP384r1MLKEM1024"
    _require_tls_support(openssl, group, pq_certificate=True)
    ca, _, pem = _tls_certificate(tmp_path, openssl, "ML-DSA-87")
    driver = request.getfixturevalue("managed_raft_driver")

    with LoopbackPortReservations("127.0.0.1") as ports, ExitStack() as stack:
        backend_ports = ports.reserve_many(2)
        frontend_ports = ports.reserve_many(2)
        routes = {}
        logs = {}
        for role, frontend, backend in zip(
            ("receiver", "donor"), frontend_ports, backend_ports, strict=True
        ):
            routes[role] = {
                "listener_port": backend,
                "url": f"https://localhost:{frontend}",
            }
            logs[role] = stack.enter_context(
                _raft_tls_proxy(
                    haproxy,
                    tmp_path / role,
                    pem,
                    group,
                    [(frontend, backend)],
                    lambda start, port=frontend: ports.handoff_to((port,), start),
                )
            )

        def run_fixture():
            return subprocess.run(
                [
                    driver,
                    "--test-filter",
                    "http host negotiates managed snapshots with enrolled peer roots",
                    "--require-no-skips",
                ],
                cwd=ZIG_ROOT,
                env={
                    **os.environ,
                    "ANTFLY_RAFT_TLS_KEY_EXCHANGE": "require_mlkem1024_mldsa87",
                    "ANTFLY_RAFT_TLS_CA_FILE": str(ca),
                    "ANTFLY_TEST_MANAGED_SNAPSHOT_TLS_PROXIES": json.dumps(routes),
                },
                check=True,
                timeout=120,
            )

        ports.handoff_to(backend_ports, run_fixture)
        for role, route in (
            ("receiver", '"POST /raft/v2/snapshot/upload/'),
            ("donor", '"GET /raft/v2/snapshot/fetch/'),
        ):
            traffic = logs[role].read_text()
            assert any(
                route in line and line.split()[5].startswith("2")
                for line in traffic.splitlines()
            ), traffic


@requires_pre_managed_server
def test_managed_upload_and_bootstrap_refuse_pre_managed_data_peer(managed_raft_driver):
    historical = resolve_binary_path(os.environ["ANTFLY_PRE_MANAGED_RAFT_BIN"])
    caps_route = "/internal/v1/capabilities"
    offer_route = "/raft/v2/snapshot-managed-capability"
    with ExitStack() as cleanup:
        peer = StatefulAntflyServer(historical, "127.0.0.1", 0)
        cleanup.callback(peer.stop)
        data_raft = f"http://127.0.0.1:{peer.data_raft_port}"
        capabilities = requests.get(data_raft + caps_route, timeout=5)
        capabilities.raise_for_status()
        advertised = capabilities.json()
        assert advertised["snapshot_transfer_protocol_version"] == 2
        assert advertised["snapshot_transfer_route_version"] == 2
        assert advertised["data_raft_batch_protocol_version"] < 79

        recorder_uri, traffic = record_traffic(
            cleanup, peer.data_raft_port, offer_route
        )
        env = {
            **os.environ,
            "ANTFLY_TEST_LEGACY_RAFT_BASE_URI": recorder_uri,
        }
        subprocess.run(
            [
                managed_raft_driver,
                "--test-filter",
                "http host negotiates managed snapshots with enrolled peer roots",
                "--require-no-skips",
            ],
            env=env,
            cwd=ZIG_ROOT,
            check=True,
            timeout=120,
        )

        probes = [
            offer
            for method, path, status, offer in traffic
            if (method, path, status) == ("POST", offer_route, 404)
        ]
        assert {offer["transfer"].get("bootstrap_term", 0) for offer in probes} == {
            0,
            3,
        }, traffic
        for offer in probes:
            assert offer["version"] == 79
            assert offer["transfer"]["group"] == 31
            assert (offer["transfer"]["from"], offer["transfer"]["to"]) == (1, 2)
            assert offer["transfer"].get("bootstrap_read", False) == bool(
                offer["transfer"].get("bootstrap_term", 0)
            )
            assert len(offer["signature"]) == 64 and offer["capsule"]
        assert all(
            (method, path) in {("GET", caps_route), ("POST", offer_route)}
            for method, path, _, _ in traffic
        ), traffic
        requests.get(data_raft + caps_route, timeout=5).raise_for_status()


@requires_pre_managed_server
def test_ordinary_raft_table_recovers_across_mixed_upgrade_and_rollback(
    managed_raft_driver,
):
    old = resolve_binary_path(os.environ["ANTFLY_PRE_MANAGED_RAFT_BIN"])
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with ExitStack() as cleanup:
        peer = StatefulAntflyServer(old, "127.0.0.1", 0)
        cleanup.callback(peer.stop)
        table = peer.api_url + "/tables/raft_upgrade"
        raft = f"http://127.0.0.1:{peer.data_raft_port}"
        recorded = []

        def observe(url):
            deadline = time.monotonic() + 30
            while True:
                response = requests.get(url, timeout=5)
                if response.status_code == 200:
                    return response.json()
                if (
                    response.status_code not in (404, 500, 503)
                    or time.monotonic() >= deadline
                ):
                    pytest.fail(
                        f"{url} returned {response.status_code} {response.text}\n{peer.debug_logs()}"
                    )
                time.sleep(0.1)

        created = requests.post(
            table, json={"num_shards": 1, "indexes": {}}, timeout=30
        )
        assert created.status_code in (200, 201, 202), created.text
        created_table = observe(table)
        assert created_table["name"] == "raft_upgrade"
        (group_id,) = created_table["shards"]
        policy_route = "/internal/v1/catalog/raft-snapshot-policy"
        metadata_uri = peer.metadata_admin_url
        deny_full = threading.Event()
        full_reads = []

        def full_catalog_read(path, body):
            if path == "/internal/v1/catalog/linearizable-snapshot" or (
                path == "/internal/v1/snapshots/read"
                and json.loads(body).get("linearizable")
            ):
                full_reads.append(path)
                return deny_full.is_set()
            return False

        recorder_uri, traffic = record_traffic(
            cleanup, peer.metadata_admin_port, policy_route, deny=full_catalog_read
        )

        for metadata, data, stage in (
            (old, old, "original"),
            (current, old, "new_metadata"),
            (current, current, "upgraded"),
            (old, current, "new_data"),
            (old, old, "rolled_back"),
        ):
            if recorded:
                peer.metadata_binary = metadata
                peer.metadata_admin_url = (
                    recorder_uri if data == current else metadata_uri
                )
                peer.binary = data
                peer.restart()

            caps = observe(raft + "/internal/v1/capabilities")
            assert caps["data_raft_batch_protocol_version"] == 78
            assert caps["snapshot_transfer_protocol_version"] == 2
            probe = requests.post(
                raft + "/raft/v2/snapshot-managed-capability", json={}, timeout=5
            )
            assert probe.status_code == 404, probe.text
            expected = (
                "not found"
                if data == old
                else "managed snapshot negotiation unavailable"
            )
            assert probe.text.strip() == expected
            projection = requests.post(
                metadata_uri + policy_route,
                json={"group_id": int(group_id)},
                headers={
                    **internal_service_headers(),
                    "X-Antfly-Routing-Remaining-Ms": "3000",
                },
                timeout=5,
            )
            if metadata == old:
                assert projection.status_code == 404
            else:
                projection.raise_for_status()
                decision = projection.json()
                assert decision["group_id"] == int(group_id)
                assert decision["table_id"] > 0 and decision["format"] == "ordinary"
                assert len(projection.content) < 512
            for key in recorded:
                assert observe(f"{table}/documents/{key}") == {"marker": key}

            written = requests.post(
                table + "/batch",
                json={"inserts": {stage: {"marker": stage}}, "sync_level": "write"},
                timeout=30,
            )
            assert written.status_code in (200, 201), written.text
            assert written.json()["status"] == "committed"
            assert observe(f"{table}/documents/{stage}") == {"marker": stage}
            recorded.append(stage)
            traffic_start = len(traffic)
            full_start = len(full_reads)
            if data == current and metadata == current:
                deny_full.set()
            checkpoint = subprocess.run(
                [
                    managed_raft_driver,
                    "--test-filter",
                    "ordinary Raft checkpoint round trips",
                    "--require-no-skips",
                ],
                env={
                    **os.environ,
                    "ANTFLY_TEST_ORDINARY_RAFT_GROUP": group_id,
                    "ANTFLY_TEST_ORDINARY_RAFT_BASE_URI": raft,
                },
                cwd=ZIG_ROOT,
                timeout=30,
            )
            deny_full.clear()
            assert checkpoint.returncode == 0, f"{stage}\n{peer.debug_logs()}"
            if data == current and metadata == old:
                assert len(full_reads) > full_start, stage
            if data == current:
                observed = [
                    status
                    for method, path, status, body in traffic[traffic_start:]
                    if method == "POST"
                    and path == policy_route
                    and body == {"group_id": int(group_id)}
                ]
                assert observed and set(observed) == {
                    404 if metadata == old else 200
                }, stage


@requires_pre_managed_server
@pytest.mark.parametrize("managed", [False, True], ids=["plain", "encrypted"])
def test_previous_package_opens_only_plain_consensus_wal(managed_raft_driver, managed):
    old = resolve_binary_path(os.environ["ANTFLY_PRE_MANAGED_RAFT_BIN"])
    with ExitStack() as cleanup:
        peer = StatefulAntflyServer(old, "127.0.0.1", 0)
        cleanup.callback(peer.stop)
        peer.data_proc.terminate()
        peer.data_proc.wait(timeout=20)
        root = peer.replica_root
        group = root / "group-31"
        assert not group.exists()
        fixture = [
            managed_raft_driver,
            "--test-filter",
            "managed Raft rollback fixture",
            "--require-no-skips",
        ]
        env = {**os.environ, "ANTFLY_TEST_RAFT_ROLLBACK_ROOT": str(root)}
        if not managed:
            env["ANTFLY_TEST_RAFT_ROLLBACK_PLAIN"] = "1"
        subprocess.run(fixture, env=env, cwd=ZIG_ROOT, check=True, timeout=30)
        offline = peer.root / "offline-wrapping-key.json"

        if managed:
            (root / "wrap.json").rename(offline)
            before = wal_fingerprint(group)
            assert any(path.name == "directory.key" for path in before)
        args = _data_command(
            old,
            host=peer.host,
            port=peer.port,
            raft_port=peer.data_raft_port,
            metadata_admin_base_uri=peer.metadata_admin_url,
            root=peer.root,
        )
        args[args.index("--replica-catalog-path") + 1] = str(root / "replicas.txt")
        with (peer.root / "rollback.log").open("w+") as log:
            # Keep the same incarnation, registration, metadata owner and ports.
            peer.port_reservations.ensure_reserved(*peer.data_ports)
            old_data = peer.port_reservations.handoff_to(
                peer.data_ports,
                lambda: subprocess.Popen(
                    args, cwd=peer.root, stdout=log, stderr=subprocess.STDOUT
                ),
            )
            peer.data_proc = old_data
            if managed:
                assert old_data.wait(timeout=30) != 0
                log.seek(0)
                diagnostics = log.read()
                assert "startup failed" in diagnostics, diagnostics
                assert "StorageKernelFailure" in diagnostics, diagnostics
                assert "data api listening" not in diagnostics, diagnostics
                assert wal_fingerprint(group) == before
                offline.rename(root / "wrap.json")
                subprocess.run(
                    fixture,
                    env={**env, "ANTFLY_TEST_RAFT_ROLLBACK_VERIFY": "1"},
                    cwd=ZIG_ROOT,
                    check=True,
                    timeout=30,
                )
            else:
                deadline = time.monotonic() + 30
                while True:
                    assert old_data.poll() is None
                    try:
                        observed = requests.get(
                            f"http://{peer.host}:{peer.data_raft_port}/internal/v1/capabilities",
                            timeout=1,
                        )
                        if observed.status_code == 200:
                            assert (
                                observed.json()["data_raft_batch_protocol_version"]
                                == 78
                            )
                            break
                    except requests.ConnectionError:
                        pass
                    assert time.monotonic() < deadline
                    time.sleep(0.1)


@pytest.mark.parametrize(
    ("driver_env", "compatible", "advanced"),
    [
        pytest.param(
            "ANTFLY_PRE_ROW_DECODER_RAFT_TEST_BIN",
            "ordinary",
            "conditional",
            id="pre-conditional",
        ),
        pytest.param(
            "ANTFLY_PRE_REAFFIRMED_RAFT_TEST_BIN",
            "conditional",
            "reaffirmed",
            id="pre-reaffirmation",
        ),
        pytest.param(
            "ANTFLY_PRE_OPERATION_RAFT_TEST_BIN",
            "reaffirmed",
            "operation",
            id="pre-operation",
        ),
        pytest.param(
            "ANTFLY_PRE_NO_MATCH_RAFT_TEST_BIN",
            "operation",
            "no-match",
            id="pre-no-match",
        ),
    ],
)
@pytest.mark.parametrize("wal_format", ["unchanged", "delta", "checkpoint"])
def test_previous_encrypted_wal_reader_obeys_format_floor(
    request, tmp_path, wal_format, driver_env, compatible, advanced
):
    previous_binary = os.environ.get(driver_env)
    if previous_binary is None:
        pytest.skip(f"set {driver_env} to the preserved reader")
    current = request.getfixturevalue("managed_raft_driver")
    previous = resolve_binary_path(previous_binary)
    fixture_args = [
        "--test-filter",
        "managed Raft rollback fixture",
        "--require-no-skips",
    ]
    env = {**os.environ, "ANTFLY_TEST_RAFT_ROLLBACK_ROOT": str(tmp_path)}
    floor = compatible if wal_format == "unchanged" else advanced
    if floor != "ordinary":
        env["ANTFLY_TEST_RAFT_ROLLBACK_FENCED"] = "1"
    if floor == "reaffirmed":
        env["ANTFLY_TEST_RAFT_ROLLBACK_REAFFIRMED"] = "1"
    if floor == "operation":
        env["ANTFLY_TEST_RAFT_ROLLBACK_OPERATION"] = "1"
    if floor == "no-match":
        env["ANTFLY_TEST_RAFT_ROLLBACK_NO_MATCH"] = "1"
    if wal_format == "delta":
        env["ANTFLY_TEST_RAFT_ROLLBACK_DELTA"] = "1"
    subprocess.run(
        [current, *fixture_args],
        env=env,
        cwd=ZIG_ROOT,
        check=True,
        timeout=30,
    )
    group = tmp_path / "group-31"

    before = wal_fingerprint(group)
    assert any(path.name == "directory.key" for path in before)
    env["ANTFLY_TEST_RAFT_ROLLBACK_VERIFY"] = "1"
    observed = subprocess.run(
        [previous, *fixture_args],
        env=env,
        cwd=ZIG_ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    diagnostics = observed.stdout + observed.stderr
    if wal_format == "unchanged":
        assert observed.returncode == 0, diagnostics
    else:
        assert observed.returncode != 0, diagnostics
        assert "UnsupportedReplicaStateVersion" in diagnostics
    assert wal_fingerprint(group) == before
    subprocess.run(
        [current, *fixture_args],
        env=env,
        cwd=ZIG_ROOT,
        check=True,
        timeout=30,
    )
