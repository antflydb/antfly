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
from email.message import Message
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
            "-Dlocal-inference=false",
            "-Dstrip=true",
            "-j1",
        ],
        cwd=ZIG_ROOT,
        check=True,
        timeout=3600,
    )
    return str(ZIG_ROOT / "zig-out/bin/managed-raft-recovery-tests")


@pytest.mark.parametrize("late", [False, True], ids=["live", "after-exit"])
@pytest.mark.parametrize("rolling", [False, True], ids=["all-hosts", "rolling-keys"])
def test_encrypted_raft_handoff_verifies_durable_placement_pair(
    managed_raft_driver, tmp_path, monkeypatch, late, rolling
):
    monkeypatch.syspath_prepend(str(ZIG_ROOT.parent / "scripts"))
    from recovery.raft_placement import (
        ENDPOINT,
        PlacementBusy,
        collect,
        collect_after_exit,
        collect_during_restart,
    )

    from recovery.replica_roster import (
        check_placement_sample,
        check_raft_restart_cut,
        raft_committed_placements,
        raft_outage_placements,
    )

    # Use a throwaway service identity for this loopback fixture only.
    monkeypatch.setenv("ANTFLY_INTERNAL_SERVICE_SECRET", os.urandom(32).hex())
    monkeypatch.setenv("ANTFLY_INTERNAL_SERVICE_ISSUER", "raft-placement-test")
    # The approved roster is independent of the observed WAL reports.
    stages = []
    for joint in (True, False):
        group = dict(voters=["1", "2", "4"], quorum=2)
        generations = {"1": 0, "2": 0, "4": 0}
        if joint:
            group["outgoing"] = dict(voters=["1", "2", "3"], quorum=2)
            generations["3"] = 0
        stages.append(
            dict(
                groups={"3021": group},
                placement=dict(backend="raft", generations={"3021": generations}),
            )
        )

    def read_stage(urls, stage, *, offline=None, boundary=False):
        assert len(urls) == len(set(urls)) == 4
        ports = []
        for node, url in enumerate(urls, 1):
            if node == offline:
                assert url == ""
                ports.append(None)
                continue
            match = re.fullmatch(r"http://127[.]0[.]0[.]1:([0-9]+)", url)
            assert match, url
            ports.append(int(match[1]))

        def request(
            node, method, path, body, *, timeout, max_bytes, expected=200, auth=True
        ):
            assert node != offline
            headers = {"Content-Type": "application/json"}
            if auth:
                headers.update(internal_service_headers())
            if auth == "invalid":
                headers["X-Antfly-Trusted-Principal"] = "invalid-fixture-token"
            connection = http.client.HTTPConnection(
                "127.0.0.1", ports[node - 1], timeout=timeout
            )
            try:
                connection.request(method, path, body, headers)
                response = connection.getresponse()
                data = response.read(max_bytes + 1)
                if response.status == 503 and expected == 200:
                    assert data == b"Raft placement unavailable"
                    if "outgoing" not in stage["groups"]["3021"]:
                        (tmp_path / "stable.busy").touch()
                    raise PlacementBusy()
                assert response.status == expected, (response.status, data)
                if expected == 200:
                    assert response.getheader("Cache-Control") == "no-store"
                return data
            finally:
                connection.close()

        if offline is not None:
            return collect_during_restart(stage, request, offline=offline, timeout=15)
        if boundary:
            return collect(stage, request, timeout=15)
        if late:
            reports = collect_after_exit(stages, request, timeout=15)
            wrong_exit = reports[1][0]["membership_index"] + 1
            request(
                1,
                "POST",
                ENDPOINT,
                json.dumps(
                    dict(group_id=3021, node_id=1, prior_to_exit=wrong_exit)
                ).encode(),
                timeout=5,
                max_bytes=4096,
                expected=409,
            )
        else:
            reports = collect(stage, request, timeout=15)
        # Legacy unauthenticated ingress is enabled on the fixture. The
        # endpoint itself must still require an authenticated service.
        for node, body, expected, auth in (
            (1, b'{"group_id":3021,"node_id":1}', 401, False),
            (1, b'{"group_id":3021,"node_id":1}', 401, "invalid"),
            (1, b'{"group_id":3021,"node_id":1,"node_id":1}', 400, True),
            (1, b'{"group_id":3021,"node_id":1}' + b" " * 256, 413, True),
            (1, b'{"group_id":3022,"node_id":1}', 409, True),
            (1, b'{"group_id":3021,"node_id":2}', 409, True),
            (1, b'{"group_id":3021,"node_id":1,"voters":[1]}', 400, True),
            (1, b'{"group_id":0,"node_id":1}', 400, True),
        ):
            request(
                node,
                "POST",
                ENDPOINT,
                body,
                timeout=5,
                max_bytes=4096,
                expected=expected,
                auth=auth,
            )
        if "outgoing" not in stage["groups"]["3021"]:
            request(
                3,
                "POST",
                ENDPOINT,
                b'{"group_id":3021,"node_id":3}',
                timeout=5,
                max_bytes=4096,
                expected=409,
            )
        return reports

    def wait_for_endpoints(label):
        deadline = time.monotonic() + 45
        while process.poll() is None and time.monotonic() < deadline:
            try:
                return json.loads((tmp_path / label).read_bytes())
            except (FileNotFoundError, json.JSONDecodeError):
                time.sleep(0.02)
        pytest.fail((tmp_path / "driver.log").read_text())

    boundaries = {}

    def restart_boundary(label, offline=None):
        captured = read_stage(
            wait_for_endpoints(label), stages[0], offline=offline, boundary=True
        )
        if offline is None:
            reports = raft_committed_placements(captured, stages[0])
        else:
            reports = raft_outage_placements(captured, stages[0], offline=offline)
        boundaries[label] = captured, reports
        (tmp_path / (label + ".done")).touch()
        return reports

    live_rotation = rolling and not late
    if live_rotation:
        monkeypatch.setenv("ANTFLY_TEST_RAFT_ROLLING_DIR", str(tmp_path))
    else:
        monkeypatch.delenv("ANTFLY_TEST_RAFT_ROLLING_DIR", raising=False)
    rows = []
    if late:
        # Let the driver complete the transition without an operator read
        # or acknowledgement at either of its synchronization points.
        (tmp_path / "joint.done").touch()
        (tmp_path / "stable.busy").touch()
    with (tmp_path / "driver.log").open("w+") as log:
        process = subprocess.Popen(
            [
                managed_raft_driver,
                "--test-filter",
                "three voter encrypted Raft quorum rotates each disk"
                if rolling
                else "three voter encrypted Raft quorum resumes committed joint voter swap",
                "--require-no-skips",
            ],
            cwd=ZIG_ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            env={**os.environ, "ANTFLY_TEST_RAFT_PLACEMENT_DIR": str(tmp_path)},
        )
        try:
            previous = None
            if live_rotation:
                for role, node in (("departing", 3), ("continuing", 2)):
                    before = check_placement_sample(
                        restart_boundary(role + "-before"), stages[0], previous
                    )
                    during = restart_boundary(role + "-during", node)
                    after = check_placement_sample(
                        restart_boundary(role + "-after"), stages[0], before
                    )
                    cuts = check_raft_restart_cut(
                        before, during, after, stages[0], str(node)
                    )
                    # Each outage commits a distinct write on both majorities.
                    assert min(
                        row["applied_index"] for row in during["3021"].values()
                    ) > max(before.applied.values())
                    assert min(after.applied.values()) >= cuts["3021"]
                    previous = after
            for label, stage in zip(("joint", "stable"), stages, strict=True):
                if late and label == "joint":
                    continue
                urls = wait_for_endpoints(label)
                if label == "stable":
                    assert urls == json.loads((tmp_path / "joint").read_bytes())
                if late:
                    rows = read_stage(urls, stage)
                else:
                    rows.append(read_stage(urls, stage))
                if label == "joint" or late:
                    if live_rotation:
                        check_placement_sample(
                            raft_committed_placements(rows[0], stage), stage, previous
                        )
                    joint_path = tmp_path / "joint-reports"
                    data = json.dumps(rows[0]).encode()
                    joint_path.write_bytes(data)
                    joint_pin = hashlib.sha256(data).hexdigest()
                (tmp_path / (label + ".done")).touch()
            assert (tmp_path / "stable.busy").exists()
            assert process.wait(timeout=45) == 0, (tmp_path / "driver.log").read_text()
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        log.seek(0)
        captured = re.findall(
            r"^antfly-raft-(joint|stable)-reports (.+)$", log.read(), re.MULTILINE
        )
        assert [name for name, _ in captured] == ["joint", "stable"]
        assert rows == [json.loads(raw) for _, raw in captured]

    def verify(reports, *extra, approved=stages):
        args = [
            sys.executable,
            str(ZIG_ROOT.parent / "scripts/verify_raft_placement.py"),
        ]
        for field, raw in (("stage", json.dumps(approved)), ("reports", reports)):
            path = tmp_path / field
            data = raw.encode()
            path.write_bytes(data)
            args.extend(
                [
                    f"--{field}",
                    str(path),
                    f"--{field}-sha256",
                    hashlib.sha256(data).hexdigest(),
                ]
            )
        return subprocess.run(
            [*args, *extra], capture_output=True, text=True, timeout=30
        )

    if live_rotation:
        for role, node in (("departing", 3), ("continuing", 2)):
            phases = ("before", "during", "after")
            raw = {part: boundaries[f"{role}-{part}"][0] for part in phases}
            receipt = verify(
                json.dumps(raw), "--restarting-voter", str(node), approved=stages[0]
            )
            assert receipt.returncode == 0, receipt.stderr
            assert json.loads(receipt.stdout) == {
                f"placement_{part}": boundaries[f"{role}-{part}"][1] for part in phases
            }
            raw["after"] = raw["before"]
            stale = verify(
                json.dumps(raw), "--restarting-voter", str(node), approved=stages[0]
            )
            assert stale.returncode != 0 and not stale.stdout

    result = verify(json.dumps(rows))
    assert result.returncode == 0, result.stderr
    resumed = verify(
        json.dumps(rows[1]),
        "--joint-reports",
        str(joint_path),
        "--joint-reports-sha256",
        joint_pin,
    )
    assert resumed.returncode == 0, resumed.stderr
    assert resumed.stdout == result.stdout
    joint, stable = [
        stage["committed_placements"]["3021"] for stage in json.loads(result.stdout)
    ]
    assert set(joint) == {"1", "2", "3", "4"}
    assert set(stable) == {"1", "2", "4"}
    assert min(r["membership_index"] for r in stable.values()) > max(
        r["applied_index"] for r in joint.values()
    )
    # Re-pin an incomplete capture so only the coverage check can reject it.
    rows[0] = [r for r in rows[0] if r["node_id"] != 3]
    rejected = verify(json.dumps(rows))
    assert rejected.returncode == 2 and not rejected.stdout
    assert "incomplete committed voter inventory" in rejected.stderr


# Preserve duplicate peer acknowledgements for the client to check. The
# recorder owns the HTTP framing, dates and connection state.
_PEER_RESPONSE_FIELDS = (
    "Content-Type",
    "Content-Encoding",
    "ETag",
    "Retry-After",
    "X-Antfly-Backup-Cohort-Fence",
    "X-Antfly-Backup-Outcome",
    "X-Antfly-Catalog-Metadata-Group",
    "X-Antfly-Catalog-Metadata-Incarnation",
    "X-Antfly-Catalog-Mutation-Stamp",
    "X-Antfly-Catalog-Route-Fence-Ack",
    "X-Antfly-Catalog-SQL-Snapshots",
    "X-Antfly-Context-Audience",
    "X-Antfly-Credential-Filter-Applied",
    "X-Antfly-Document-Policy-Applied",
    "X-Antfly-Extension-Lifecycle-Error",
    "X-Antfly-Identity-Read-Generation",
    "X-Antfly-Metadata-Mutation-Not-Admitted",
    "X-Antfly-Metadata-Not-Leader",
    "X-Antfly-Mutation-Claim",
    "X-Antfly-Native-Backup-Receipt",
    "X-Antfly-Primary-Digest",
    "X-Antfly-Privacy-Fence",
    "X-Antfly-Raft-Batch-Outcome",
    "X-Antfly-Raft-Mutation-Outcome",
    "X-Antfly-Read-Index-Absence",
    # Catalog startup reads a retained snapshot page by page, even when
    # this recorder only observes SQL restore callbacks on other routes.
    "X-Antfly-Snapshot-Bytes",
    "X-Antfly-Snapshot-Token",
    "X-Antfly-Source-Scope-Capture",
    "X-Antfly-SQL-Completion",
    "X-Antfly-SQL-Scope-Supersession",
    "X-Antfly-SQL-Sequence-Decoder",
    "X-Antfly-Statement-Decoder",
    "X-Antfly-Statement-Participant",
    "X-Antfly-Store-Runtime-Reference",
    "X-Antfly-Table-Creation-Receipt",
    "X-Antfly-Table-Mutation-Error",
    "X-Antfly-Txn-Pre-Decision-Outcome",
    "X-Antfly-Typed-Nulls",
    "X-Antfly-Version",
)


def _peer_response_fields(headers):
    for name in _PEER_RESPONSE_FIELDS:
        for value in headers.get_all(name, ()):
            line = value.replace("\r", "").replace("\n", "")
            if line != value or not line.isascii() or not line.isprintable():
                raise ValueError("invalid peer response metadata")
            yield name, line


def test_recorder_preserves_peer_receipts_and_owns_framing():
    fields = Message()
    fields["content-type"] = "application/json"
    fields["Content-Length"] = "1234"
    fields["X-Antfly-Catalog-Route-Fence-Ack"] = "1"
    fields["x-antfly-catalog-route-fence-ack"] = "2"
    fields["Connection"] = "close"
    fields["Set-Cookie"] = "unused"
    fields["x-antfly-snapshot-token"] = "1001"
    fields["X-Antfly-Snapshot-Token"] = "1002"
    fields["X-Antfly-Snapshot-Bytes"] = "8192"
    fields["X-Antfly-Catalog-Metadata-Group"] = "1"
    fields["X-Antfly-Catalog-Metadata-Incarnation"] = "13" * 32
    fields["X-Antfly-Statement-Decoder"] = "137"
    fields["X-Antfly-Unreviewed"] = "unused"
    assert list(_peer_response_fields(fields)) == [
        ("Content-Type", "application/json"),
        ("X-Antfly-Catalog-Metadata-Group", "1"),
        ("X-Antfly-Catalog-Metadata-Incarnation", "13" * 32),
        ("X-Antfly-Catalog-Route-Fence-Ack", "1"),
        ("X-Antfly-Catalog-Route-Fence-Ack", "2"),
        ("X-Antfly-Snapshot-Bytes", "8192"),
        ("X-Antfly-Snapshot-Token", "1001"),
        ("X-Antfly-Snapshot-Token", "1002"),
        ("X-Antfly-Statement-Decoder", "137"),
    ]
    fields["X-Antfly-Version"] = "incomplete\n field"
    with pytest.raises(ValueError, match="invalid peer response metadata"):
        list(_peer_response_fields(fields))


def record_traffic(
    cleanup,
    port,
    capture_json_path,
    deny=None,
    *,
    keep_alive=False,
    before_reply=None,
    record=True,
):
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
                if record:
                    captured = (
                        json.loads(body) if self.path == capture_json_path else None
                    )
                    traffic.append((self.command, self.path, response.status, captured))
                if before_reply is not None:
                    before_reply(self.path, response.status, payload)
                try:
                    fields = list(_peer_response_fields(response.headers))
                except ValueError:
                    self.send_error(502, "invalid peer response metadata")
                    return
                self.send_response(response.status)
                for name, value in fields:
                    self.send_header(name, value)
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
                    snapshot_log=True,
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
        for role, route, required, rejection in (
            (
                "receiver",
                "upload",
                {
                    ("POST", "begin", "201"),
                    ("PUT", "chunk", "202"),
                    ("POST", "commit", "201"),
                },
                ("POST", "begin", "403"),
            ),
            (
                "donor",
                "fetch",
                {("GET", "manifest", "200"), ("GET", "chunk", "200")},
                ("GET", "manifest", "403"),
            ),
        ):
            traffic = logs[role].read_text()
            # Require one complete artifact on each leg. Separate partial
            # attempts against unrelated snapshot IDs cannot satisfy the check.
            observed = {}
            for line in traffic.splitlines():
                fields = line.split()
                if len(fields) < 3 or not fields[2].startswith(
                    f"/raft/v2/snapshot/{route}/"
                ):
                    continue
                protocol, method, path, operation, status, curve = fields
                assert curve.lower() == group.lower(), line
                assert protocol == "TLSv1.3", line
                observed.setdefault(path, set()).add((method, operation, status))
            assert any(required <= events for events in observed.values()), traffic
            assert any(rejection in events for events in observed.values()), traffic


@requires_pre_managed_server
def test_managed_upload_and_bootstrap_refuse_pre_managed_data_peer(managed_raft_driver):
    historical = resolve_binary_path(os.environ["ANTFLY_PRE_MANAGED_RAFT_BIN"])
    caps_route = "/internal/v1/capabilities"
    offer_route = "/raft/v2/snapshot-managed-capability"
    with ExitStack() as cleanup:
        peer = StatefulAntflyServer(historical, "127.0.0.1", 0, enroll_store_root=False)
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
        peer = StatefulAntflyServer(old, "127.0.0.1", 0, enroll_store_root=False)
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
        peer = StatefulAntflyServer(old, "127.0.0.1", 0, enroll_store_root=False)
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
