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

"""Secret administration and credential use through real deployment processes."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import threading
import time
import uuid
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    _data_command,
    _metadata_command,
    _serverless_combined_command,
    _standalone_stateful_command,
    internal_service_headers,
    ready_index_status,
    resolve_binary_path,
)
from helpers import table_create_not_applied
from port_reservations import LoopbackPortReservations
from store_root_fixture import (
    enroll_internal_store_root,
    local_store_proof,
    registered_store_root,
)

pytestmark = pytest.mark.e2e_resource("antfly_process")

ADMIN_TOKEN = "secret-e2e-admin-token-with-at-least-32-bytes"
KEY = "provider.api_key"
QUEPAXA = pytest.param(
    "quepaxa",
    marks=pytest.mark.skipif(
        os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
        reason="opt-in QuePaxa qualification",
    ),
)


def eventually(predicate, timeout=45):
    deadline = time.monotonic() + timeout
    while True:
        result = predicate()
        if result:
            return result
        assert time.monotonic() < deadline, "secret deployment did not converge"
        time.sleep(0.1)


def replace_json(path: Path, value):
    pending = path.with_suffix(".pending")
    pending.write_text(json.dumps(value))
    pending.replace(path)


def file_secret(path: Path, value: str | None):
    replace_json(
        path,
        {
            "secrets": []
            if value is None
            else [
                {
                    "key": KEY,
                    "value": value,
                    "created_at_ns": 1,
                    "updated_at_ns": time.time_ns(),
                }
            ]
        },
    )


class CredentialProvider:
    """An OpenAI-compatible endpoint that records credential use, not just CRUD."""

    def __init__(self):
        self.calls = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                payload = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                inputs = payload["input"]
                if isinstance(inputs, str):
                    inputs = [inputs]
                with outer.lock:
                    outer.calls.extend(
                        (text, self.headers.get("Authorization")) for text in inputs
                    )
                body = json.dumps(
                    {
                        "object": "list",
                        "data": [
                            {
                                "object": "embedding",
                                "index": i,
                                "embedding": [0.1, 0.2, 0.3],
                            }
                            for i in range(len(inputs))
                        ],
                        "model": "test",
                        "usage": {"prompt_tokens": 1, "total_tokens": 1},
                    }
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def saw(self, text, value):
        with self.lock:
            matching = [header for content, header in self.calls if text in content]
        if matching:
            assert all(header == f"Bearer {value}" for header in matching), matching
        return bool(matching)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class TableObjectStorage:
    """Small S3 HTTP fixture for serverless table lanes, separate from secrets.

    Serverless --config requires object connections. Keep those lanes local while
    native secrets use the production filesystem, S3, or GCS adapter under test.
    This fixture makes no claim about real S3 credential/CAS qualification.
    """

    def __init__(self):
        self.reject_artifact_uploads = threading.Event()
        self.objects = {}
        self.content_types = {}
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def handle_request(self):
                parsed = urlsplit(self.path)
                path = unquote(parsed.path).lstrip("/")
                bucket, _, key = path.partition("/")
                query = parse_qs(parsed.query, keep_blank_values=True)
                size = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(size) if size else b""
                status, response, headers = 200, b"", {}
                with outer.lock:
                    current = outer.objects.get(path)
                    etag = (
                        ('"' + hashlib.sha256(current).hexdigest() + '"')
                        if current is not None
                        else None
                    )
                    if self.command == "PUT":
                        # Scoped publication artifacts use graph/<domain>/<attempt>/<digest>.
                        if (
                            outer.reject_artifact_uploads.is_set()
                            and "graph" in key.split("/")
                        ):
                            status = 503
                            response = b"<Error><Code>ServiceUnavailable</Code></Error>"
                        elif (
                            self.headers.get("If-None-Match") == "*"
                            and current is not None
                        ) or (
                            self.headers.get("If-Match")
                            and self.headers["If-Match"] != etag
                        ):
                            status = 412
                        else:
                            outer.objects[path] = body
                            outer.content_types[path] = self.headers.get(
                                "Content-Type", "application/octet-stream"
                            )
                            headers["ETag"] = (
                                '"' + hashlib.sha256(body).hexdigest() + '"'
                            )
                    elif self.command == "DELETE":
                        outer.objects.pop(path, None)
                        outer.content_types.pop(path, None)
                        status = 204
                    elif self.command in ("GET", "HEAD") and not key:
                        versions = "versions" in query
                        # This fixture is an unversioned S3 bucket. Its current
                        # objects have the S3 null version; version listing is
                        # a distinct protocol from ListObjectsV2.
                        root = ET.Element(
                            "ListVersionsResult" if versions else "ListBucketResult"
                        )
                        ET.SubElement(root, "Name").text = bucket
                        ET.SubElement(root, "IsTruncated").text = "false"
                        prefix = query.get("prefix", [""])[0]
                        for name, value in sorted(outer.objects.items()):
                            if not name.startswith(bucket + "/" + prefix):
                                continue
                            entry = ET.SubElement(
                                root, "Version" if versions else "Contents"
                            )
                            ET.SubElement(entry, "Key").text = name[len(bucket) + 1 :]
                            if versions:
                                ET.SubElement(entry, "VersionId").text = "null"
                                ET.SubElement(entry, "IsLatest").text = "true"
                            ET.SubElement(entry, "Size").text = str(len(value))
                            ET.SubElement(
                                entry, "LastModified"
                            ).text = "2026-01-01T00:00:00.000Z"
                            ET.SubElement(entry, "ETag").text = (
                                '"' + hashlib.sha256(value).hexdigest() + '"'
                            )
                        response = ET.tostring(root, short_empty_elements=False)
                        headers["Content-Type"] = "application/xml"
                    elif self.command in ("GET", "HEAD") and current is not None:
                        response = current
                        headers["ETag"] = etag
                        headers["Content-Type"] = outer.content_types[path]
                        if requested := self.headers.get("Range"):
                            start, _, end = requested.removeprefix("bytes=").partition(
                                "-"
                            )
                            lo, hi = int(start), int(end) if end else len(current) - 1
                            response = current[lo : hi + 1]
                            status = 206
                            headers["Content-Range"] = f"bytes {lo}-{hi}/{len(current)}"
                    else:
                        status = 404
                        response = b"<Error><Code>NoSuchKey</Code></Error>"
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(response)

            do_GET = do_HEAD = do_PUT = do_DELETE = handle_request

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.endpoint = f"127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def test_table_object_storage_lists_unversioned_objects_and_versions():
    storage = TableObjectStorage()
    try:
        url = f"http://{storage.endpoint}/tables"
        response = requests.put(f"{url}/prefix/a&b", data=b"payload", timeout=5)
        response.raise_for_status()
        for parameters, root_name, entry_name in (
            ({"list-type": "2", "prefix": "prefix/"}, "ListBucketResult", "Contents"),
            ({"versions": "", "prefix": "prefix/"}, "ListVersionsResult", "Version"),
        ):
            response = requests.get(url, params=parameters, timeout=5)
            response.raise_for_status()
            root = ET.fromstring(response.content)
            assert root.tag == root_name
            assert root.findtext("IsTruncated") == "false"
            entries = root.findall(entry_name)
            assert len(entries) == 1
            assert entries[0].findtext("Key") == "prefix/a&b"
            assert entries[0].findtext("Size") == "7"
            if entry_name == "Version":
                assert entries[0].findtext("VersionId") == "null"
                assert entries[0].findtext("IsLatest") == "true"
        requests.delete(f"{url}/prefix/a&b", timeout=5).raise_for_status()
        response = requests.get(url, params={"versions": ""}, timeout=5)
        root = ET.fromstring(response.content)
        assert root.tag == "ListVersionsResult"
        assert root.findtext("IsTruncated") == "false"
        assert root.findall("Version") == []
        assert b"</ListVersionsResult>" in response.content
    finally:
        storage.close()


class SecretDeployment:
    def __init__(self, root: Path, mode: str, native_uri=None):
        self.root, self.mode = root, mode
        root.mkdir(parents=True)
        self.binary = resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
        )
        assert Path(self.binary).is_file(), f"Build antfly first: {self.binary}"
        self.ports = LoopbackPortReservations("127.0.0.1")
        self.nodes = []
        self.table_objects = None
        self.env = os.environ.copy()
        self.env.update(
            PROVIDER_API_KEY="environment-fallback",
            ANTFLY_SECRET_ADMIN_TOKEN=ADMIN_TOKEN,
        )
        self.keyring = root / "keyring.json"
        replace_json(
            self.keyring, {"active": "one", "keys": [{"id": "one", "key": "11" * 32}]}
        )
        self.fallback = root / "fallback.json"
        file_secret(self.fallback, "file-fallback")
        self.native_file = root / "native.json"
        self.reader_key = root / "reader.key"
        self.reader_key.write_text("22" * 32)
        self.data_key = root / "data-reader.key"
        self.data_key.write_text("22" * 32)
        self.native_uri = native_uri or f"file://{root / 'secrets'}"
        if mode == "serverless" and native_uri is None:
            (root / "secrets/buckets/native-secrets").mkdir(parents=True)

    def config(self, native):
        cfg = {
            "secrets": {
                "native": native,
                "sources": [
                    {"name": "mounted", "type": "file", "path": str(self.fallback)}
                ],
            },
            "replication_factor": 1,
            "default_shards_per_table": 1,
            "remote_content": {"security": {"block_private_ips": False}},
        }

        if self.mode == "serverless":
            cfg.update(
                {
                    "deployment_mode": "serverless",
                    "storage": {
                        "engine": "object",
                        "object": {
                            "connection": "tables",
                            "bucket": "tables",
                            "prefix": f"worker-{len(self.nodes)}",
                        },
                    },
                    "connections": {
                        "tables": {
                            "kind": "external_io",
                            "capabilities": ["storage.primary"],
                            "external_io": {
                                "protocol": "s3",
                                "addressing_style": "path",
                                "endpoint": self.table_objects.endpoint,
                                "use_ssl": False,
                                "region": "us-east-1",
                                "buckets": ["tables"],
                                "credentials": {
                                    "source": "static",
                                    "access_key_id": "test",
                                    "secret_access_key": "test",
                                },
                            },
                        }
                    },
                }
            )
        return cfg

    def add(self, name, command, ports, config, env=None):
        path = self.root / f"{name}.json"
        replace_json(path, config)
        if "--config" in command:
            command[command.index("--config") + 1] = str(path)
        else:
            command += ["--config", str(path)]
        node = {
            "name": name,
            "command": command,
            "ports": ports,
            "env": env or self.env,
            "url": f"http://127.0.0.1:{ports[-1]}",
            "proc": None,
        }
        self.nodes.append(node)
        self.start(node)
        return node

    def start(self, node):
        log = (self.root / f"{node['name']}.log").open("ab")
        try:
            node["proc"] = self.ports.handoff_to(
                node["ports"],
                lambda: subprocess.Popen(
                    node["command"],
                    env=node["env"],
                    cwd=REPO_ROOT,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                ),
            )
        finally:
            log.close()

    def stop(self, node):
        proc = node["proc"]
        if proc and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)

    def restart(self, node):
        self.stop(node)
        # The original reservation has been handed off; reacquire before restart.
        self.ports.ensure_reserved(*node["ports"])
        if "--quepaxa-catalog" in node["command"]:
            profile = Path(
                node["command"][node["command"].index("--quepaxa-catalog") + 1]
            )
            replace_json(
                profile, {**json.loads(profile.read_text()), "mode": "recover"}
            )
        self.start(node)
        self.ready(node)

    def ready(self, node):
        def check():
            assert node["proc"].poll() is None, (
                self.root / f"{node['name']}.log"
            ).read_text()[-12000:]
            try:
                return self.request(node, "GET", "/secrets").status_code == 200
            except requests.RequestException:
                return False

        eventually(check)

    def request(self, node, method, path, **kwargs):
        headers = (
            {"Authorization": f"Bearer {ADMIN_TOKEN}"}
            if self.mode == "serverless"
            else {}
        )
        headers.update(kwargs.pop("headers", {}))
        prefix = (
            "" if self.mode == "serverless" and path.startswith("/tables") else "/db/v1"
        )
        return requests.request(
            method,
            f"{node['url']}{prefix}{path}",
            headers=headers,
            timeout=15,
            **kwargs,
        )

    def launch(self):
        quepaxa = self.mode == "quepaxa"
        host = "127.0.0.1"
        if self.mode == "standalone":
            port = self.ports.reserve()
            node = self.add(
                "standalone",
                _standalone_stateful_command(
                    self.binary, host=host, port=port, root=self.root
                ),
                [port],
                self.config({"path": str(self.native_file)}),
            )
            self.admin = self.consumer = node
        elif self.mode == "serverless":
            self.table_objects = TableObjectStorage()
            for i in range(2):
                root = self.root / f"worker-{i}"
                root.mkdir()
                env = self.env.copy()
                for kind in ("artifacts", "manifests", "wal", "progress", "catalog"):
                    env.pop(f"ANTFLY_SERVERLESS_{kind.upper()}_URI", None)
                port = self.ports.reserve()
                self.add(
                    f"serverless-{i}",
                    _serverless_combined_command(
                        self.binary, host=host, port=port, root=root
                    ),
                    [port],
                    self.config(
                        {
                            "backend": "serverless",
                            "path": self.native_uri,
                            "keyring_path": str(self.keyring),
                        }
                    ),
                    env,
                )
            self.admin, self.consumer = self.nodes
        else:
            ports = [self.ports.reserve_many(2) for _ in range(3)]
            metadata = {
                "raft_urls": {
                    str(i + 1): f"http://{host}:{p[0]}" for i, p in enumerate(ports)
                },
                "orchestration_urls": {
                    str(i + 1): f"http://{host}:{p[1]}" for i, p in enumerate(ports)
                },
            }
            if quepaxa:
                self.env["ANTFLY_QUEPAXA_PEER_KEY"] = os.urandom(32).hex()
                incarnation = uuid.uuid4().hex
            for i, p in enumerate(ports):
                root = self.root / f"metadata-{i}"
                root.mkdir()
                cfg = self.config(
                    {
                        "backend": "distributed",
                        "keyring_path": str(self.keyring),
                        "grants": [
                            {
                                "name": "data",
                                "credential_path": str(self.reader_key),
                                "keys": [KEY],
                            }
                        ],
                    }
                )
                cfg["metadata"] = metadata
                command = _metadata_command(
                    self.binary, host=host, raft_port=p[0], admin_port=p[1], root=root
                )
                if quepaxa:
                    cfg["replication_factor"] = 3
                    profile = root / "catalog.json"
                    replace_json(
                        profile,
                        {
                            "group": (1 << 63) | 1,
                            "incarnation": incarnation,
                            "mode": "provision",
                            "initial_placement": True,
                            "initial_placement_backend": "quepaxa",
                        },
                    )
                    command += ["--quepaxa-catalog", str(profile)]
                self.add(f"metadata-{i}", command + ["--id", str(i + 1)], p, cfg)
            for node in self.nodes:
                self.ready(node)
            self.replica_roots = {}
            for node_id in range(4, 7 if quepaxa else 5):
                data_name = "data" if node_id == 4 else f"data-{node_id}"
                api_port, raft_port = self.ports.reserve_many(2)
                cfg = self.config(
                    {
                        "backend": "distributed",
                        "reader": {
                            "name": "data",
                            "credential_path": str(self.data_key),
                            "urls": [n["url"] for n in self.nodes[:3]],
                        },
                    }
                )
                cfg["metadata"] = metadata
                command = _data_command(
                    self.binary,
                    host=host,
                    port=api_port,
                    raft_port=raft_port,
                    metadata_admin_base_uri=self.nodes[0]["url"],
                    root=self.root / data_name,
                )
                for node in self.nodes[1:3]:
                    command += ["--metadata-api", node["url"]]
                command[command.index("--node-id") + 1] = str(node_id)
                command[command.index("--store-id") + 1] = str(node_id)
                if quepaxa:
                    cfg["replication_factor"] = 3
                    command.append("--quepaxa-data")
                node = self.add(data_name, command, [raft_port, api_port], cfg)
                self.replica_roots[node_id] = self.root / data_name / "data-replicas"
                if node_id == 4:
                    self.consumer = node
            self.admin = self.nodes[1]
        for node in self.nodes:
            self.ready(node)
        return self

    def metadata_leader(self):
        for node in self.nodes[:3]:
            if node["proc"].poll() is not None:
                continue
            try:
                response = requests.get(
                    f"{node['url']}/metadata/v1/status",
                    headers=internal_service_headers(),
                    timeout=3,
                )
            except (requests.ConnectionError, requests.Timeout):
                continue
            if response.status_code == 503:
                continue
            response.raise_for_status()
            if response.json().get("metadata_raft_role") == "leader":
                return node
        return None

    def enroll_consumer_roots(self):
        def authorities():
            if self.mode == "quepaxa":
                return [node["url"] for node in self.nodes[:3]]
            leader = self.metadata_leader()
            return [] if leader is None else [leader["url"]]

        def registered():
            voters = authorities()
            if not voters:
                return None
            try:
                if self.mode == "quepaxa":
                    response = requests.post(
                        f"{voters[0]}/internal/v1/catalog/linearizable-snapshot",
                        json={},
                        headers=internal_service_headers(),
                        timeout=3,
                    )
                else:
                    response = requests.get(
                        f"{voters[0]}/metadata/v1/admin/snapshot", timeout=3
                    )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if response.status_code == 503:
                return None
            response.raise_for_status()
            snapshot = response.json()
            if all(registered_store_root(snapshot, n) for n in self.replica_roots):
                return snapshot["status"]["metadata_incarnation"]
            return None

        incarnation = eventually(registered)
        for node_id, root in self.replica_roots.items():
            proof = local_store_proof(self.binary, root, node_id, incarnation)
            enroll_internal_store_root(
                proof, authorities, lambda: "consumer root enrollment failed"
            )

    def put(self, value, key=KEY, node=None):
        response = self.request(
            node or self.admin, "PUT", f"/secrets/{key}", json={"value": value}
        )
        assert response.status_code == 200, response.text
        assert "application/json" in response.headers["Content-Type"]
        assert value not in response.text
        return response.json()

    def metadata(self, node=None):
        response = self.request(node or self.consumer, "GET", "/secrets")
        assert response.status_code == 200, response.text
        assert "application/json" in response.headers["Content-Type"]
        entries = response.json()["secrets"]
        assert all("value" not in entry for entry in entries)
        if self.mode == "serverless":
            assert response.headers["Cache-Control"] == "no-store"
        return {entry["key"]: entry for entry in entries}

    def close(self):
        for node in reversed(self.nodes):
            self.stop(node)
        self.ports.close()
        if self.table_objects:
            self.table_objects.close()


@pytest.fixture
def provider():
    server = CredentialProvider()
    try:
        yield server
    finally:
        server.close()


def assert_committed_write(response):
    assert response.status_code in (200, 201, 202), response.text
    if response.status_code == 202:
        assert response.json()["status"] in (
            "committed_visibility_pending",
            "committed_repair_required",
            "committed_repair_unavailable",
        ), response.text


def create_consumer(deployment, provider):
    if deployment.mode in ("distributed", "quepaxa"):
        deployment.enroll_consumer_roots()

    def create():
        response = deployment.request(
            deployment.consumer,
            "PUT" if deployment.mode == "serverless" else "POST",
            "/tables/secret_consumer",
            json={
                "created_at_ns": 100,
                "policy": {
                    "chunk_embeddings_enabled": True,
                    "chunk_embeddings_publish_min_pending_records": 1,
                },
            }
            if deployment.mode == "serverless"
            else {"num_shards": 1},
        )
        if table_create_not_applied(response):
            return False
        assert_committed_write(response)
        return True

    eventually(create)

    def visible():
        # The serverless catalog exposes table records through its list route;
        # GET /tables/{name} is a stateful API route.
        path = (
            "/tables" if deployment.mode == "serverless" else "/tables/secret_consumer"
        )
        response = deployment.request(deployment.consumer, "GET", path)
        if response.status_code != 200:
            return False
        if deployment.mode == "serverless":
            return any(
                table["table_name"] == "secret_consumer" for table in response.json()
            )
        return True

    eventually(visible)
    response = deployment.request(
        deployment.consumer,
        "POST",
        "/tables/secret_consumer/indexes/embedding",
        json={
            "name": "embedding",
            "type": "embeddings",
            "field": "text",
            "dimension": 3,
            "chunker": {
                "provider": "antfly",
                "model": "fixed",
                "text": {"target_tokens": 256},
            },
            "embedder": {
                "provider": "openai",
                "model": "test",
                "url": provider.url,
                "api_key": "${secret:provider.api_key}",
            },
        },
    )
    assert response.status_code in (200, 201, 202), response.text
    if deployment.mode in ("distributed", "quepaxa"):
        # The index definition can commit before the shard installs the
        # embedding producer. Wait for the public projection before issuing
        # the one write whose provider observation we are testing.
        def queryable():
            response = deployment.request(
                deployment.consumer, "GET", "/tables/secret_consumer/indexes/embedding"
            )
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            return ready_index_status(response.json(), until="queryable")

        eventually(queryable)


def use_secret(deployment, provider, expected):
    marker = uuid.uuid4().hex
    response = deployment.request(
        deployment.consumer,
        "POST",
        "/tables/secret_consumer/batch",
        json={
            "inserts": {marker: {"text": marker}},
            "sync_level": "write",
        },
    )
    assert_committed_write(response)

    def observed():
        assert deployment.consumer["proc"].poll() is None, (
            deployment.root / f"{deployment.consumer['name']}.log"
        ).read_text()[-12000:]
        return provider.saw(marker, expected)

    eventually(observed)


@pytest.mark.parametrize("mode", ["standalone", "distributed", "serverless", QUEPAXA])
def test_secret_runtime_rotation_restart_and_fallback(tmp_path, mode, provider):
    deployment = SecretDeployment(tmp_path / mode, mode)
    try:
        deployment.launch()
        first = deployment.put("native-first-credential")
        assert deployment.metadata()[KEY]["source"] == "native"
        create_consumer(deployment, provider)
        use_secret(deployment, provider, "native-first-credential")
        second = deployment.put("native-rotated-credential")
        if mode != "standalone":
            assert second["revision"] > first["revision"]
            assert deployment.metadata()[KEY]["revision"] == second["revision"]
        use_secret(deployment, provider, "native-rotated-credential")
        deployment.restart(deployment.consumer)
        use_secret(deployment, provider, "native-rotated-credential")
        response = deployment.request(deployment.admin, "DELETE", f"/secrets/{KEY}")
        assert response.status_code == 204, response.text
        use_secret(deployment, provider, "file-fallback")
        file_secret(deployment.fallback, None)
        use_secret(deployment, provider, "environment-fallback")
        if mode == "standalone":
            file_secret(deployment.native_file, "external-rotation")
            use_secret(deployment, provider, "external-rotation")
        else:
            # A missing wrapping key must fail closed instead of using fallback.
            deployment.put("native-encrypted-credential")
            saved = deployment.keyring.read_bytes()
            deployment.keyring.write_text("{}")
            # Listing need not decrypt, but an actual provider invocation must.
            marker = uuid.uuid4().hex
            response = deployment.request(
                deployment.consumer,
                "POST",
                "/tables/secret_consumer/batch",
                json={
                    "inserts": {marker: {"text": marker}},
                    "sync_level": "write",
                },
            )
            assert response.status_code in (200, 201, 500, 503), response.text
            time.sleep(2)
            with provider.lock:
                assert not any(marker in text for text, _ in provider.calls)
            deployment.keyring.write_bytes(saved)
            use_secret(deployment, provider, "native-encrypted-credential")
        for log in deployment.root.glob("*.log"):
            assert "native-first-credential" not in log.read_text(errors="replace")
            assert "native-rotated-credential" not in log.read_text(errors="replace")
    finally:
        deployment.close()


def test_serverless_secret_admin_auth_and_concurrent_writers(tmp_path):
    deployment = SecretDeployment(tmp_path / "serverless", "serverless")
    try:
        deployment.launch()
        for method, path in [
            ("GET", "/secrets"),
            ("PUT", f"/secrets/{KEY}"),
            ("DELETE", f"/secrets/{KEY}"),
        ]:
            response = requests.request(
                method,
                f"{deployment.admin['url']}/db/v1{path}",
                json={"value": "denied"},
                timeout=5,
            )
            assert response.status_code == 401
            assert response.headers["Cache-Control"] == "no-store"
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(
                    lambda i: deployment.put(
                        f"value-{i}", key=f"key-{i}", node=deployment.nodes[i]
                    ),
                    range(2),
                )
            )
        assert len({entry["revision"] for entry in results}) == 2
        for node in deployment.nodes:
            assert {"key-0", "key-1"} <= deployment.metadata(node).keys()
            deployment.restart(node)
            assert {"key-0", "key-1"} <= deployment.metadata(node).keys()
    finally:
        deployment.close()


@pytest.mark.parametrize("backend", ["raft", QUEPAXA])
def test_distributed_secret_concurrent_publications(tmp_path, backend):
    mode = "distributed" if backend == "raft" else backend
    deployment = SecretDeployment(tmp_path / mode, mode)
    try:
        deployment.launch()
        voters = deployment.nodes[:3]
        start = threading.Barrier(2)

        def publish(i):
            start.wait(timeout=10)
            return deployment.put(f"value-{i}", key=f"key-{i}", node=voters[i])

        with ThreadPoolExecutor(max_workers=2) as pool:
            entries = list(pool.map(publish, range(2)))
        revisions = {f"key-{i}": entry["revision"] for i, entry in enumerate(entries)}
        assert len(set(revisions.values())) == 2
        deployment.restart(voters[2])
        for node in voters:
            metadata = deployment.metadata(node)
            assert {key: metadata[key]["revision"] for key in revisions} == revisions
        assert revisions.keys().isdisjoint(deployment.metadata())
    finally:
        deployment.close()


@pytest.mark.parametrize("backend", ["raft", QUEPAXA])
def test_distributed_secret_follower_failover_revocation_and_outage(
    tmp_path, provider, backend
):
    mode = "distributed" if backend == "raft" else backend
    deployment = SecretDeployment(tmp_path / mode, mode)
    try:
        deployment.launch()
        metadata = deployment.nodes[:3]

        # Raft needs a live leader. Any QuePaxa voter can accept the CAS.
        original = (
            eventually(deployment.metadata_leader) if backend == "raft" else metadata[0]
        )
        deployment.admin = next(node for node in metadata if node is not original)
        # Even an authenticated data node cannot submit a publication using
        # only the internal service identity and a fabricated keyring grant.
        forged = requests.post(
            original["url"] + "/internal/v1/secrets:publish",
            data=b"\x01\x00\x00\x00x" + bytes(8),
            headers=internal_service_headers(),
            timeout=5,
        )
        if backend == "raft":
            assert forged.status_code == 403, forged.text
        else:
            # QuePaxa never mounts Raft's forwarding handler.
            assert forged.status_code in (403, 404), forged.text
        before = deployment.metadata(original)[KEY]
        assert not before["managed"]
        expected_revision = (before.get("revision") or 0) + 1
        response = deployment.request(
            deployment.admin,
            "PUT",
            f"/secrets/{KEY}",
            json={"value": "follower-committed-secret"},
        )
        if response.status_code == 503:
            assert response.text == (
                "secret write outcome unknown; inspect the committed revision before retrying"
            )

            # This deployment has one writer. Confirm its first publication on
            # the leader, then verify the actual value through the provider.
            def read_committed():
                entry = deployment.metadata(original)[KEY]
                return entry if entry.get("revision") == expected_revision else None

            committed = eventually(read_committed)
        else:
            assert response.status_code == 200, response.text
            committed = response.json()
        assert committed["revision"] == expected_revision
        create_consumer(deployment, provider)
        use_secret(deployment, provider, "follower-committed-secret")
        original["proc"].kill()
        original["proc"].wait(timeout=10)
        replacement = (
            eventually(deployment.metadata_leader) if backend == "raft" else metadata[2]
        )
        assert replacement is not original
        deployment.admin = replacement
        assert deployment.metadata()[KEY]["revision"] == committed["revision"]
        updated = deployment.put("post-election-secret")
        use_secret(deployment, provider, "post-election-secret")
        deployment.restart(original)
        # HTTP readiness can precede replay of the commit made during downtime.
        eventually(
            lambda: (
                deployment.metadata(original)[KEY]["revision"] == updated["revision"]
            )
        )
        assert deployment.metadata()[KEY]["revision"] == updated["revision"]
        # Internal service identity alone cannot read ungranted names.
        deployment.put("not-granted", key="private.api_key")
        assert "private.api_key" not in deployment.metadata()
        assert (
            deployment.request(
                deployment.consumer,
                "PUT",
                f"/secrets/{KEY}",
                json={"value": "read-only"},
            ).status_code
            == 503
        )
        deployment.data_key.write_text("33" * 32)
        assert (
            deployment.request(deployment.consumer, "GET", "/secrets").status_code
            == 503
        )
        deployment.data_key.write_text("22" * 32)
        use_secret(deployment, provider, "post-election-secret")
        for node in metadata:
            deployment.stop(node)
        # Local mounted/environment fallback must not mask native unavailability.
        assert (
            deployment.request(deployment.consumer, "GET", "/secrets").status_code
            == 503
        )
    finally:
        deployment.close()


@pytest.mark.objectstore_integration
@pytest.mark.parametrize("backend,scheme", [("S3", "s3"), ("GCS", "gs")])
def test_cloud_secret_conditional_publication(tmp_path, backend, scheme):
    if os.getenv(f"OBJECTSTORE_{backend}_INTEGRATION") != "1":
        pytest.skip(f"OBJECTSTORE_{backend}_INTEGRATION=1 required")
    bucket = os.environ[f"OBJECTSTORE_{backend}_TEST_BUCKET"]
    # Isolated namespace in an explicitly configured qualification bucket.
    uri = f"{scheme}://{bucket}/antfly-secret-e2e/{uuid.uuid4().hex}"
    deployment = SecretDeployment(tmp_path / backend, "serverless", uri)
    try:
        deployment.launch()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(
                    lambda i: deployment.put(
                        f"cloud-{i}", key=f"key-{i}", node=deployment.nodes[i]
                    ),
                    range(2),
                )
            )
        assert len({item["revision"] for item in results}) == 2
        for node in deployment.nodes:
            deployment.restart(node)
            assert {"key-0", "key-1"} <= deployment.metadata(node).keys()
        for i in range(2):
            assert (
                deployment.request(
                    deployment.admin, "DELETE", f"/secrets/key-{i}"
                ).status_code
                == 204
            )
        assert not ({"key-0", "key-1"} & deployment.metadata().keys())
    finally:
        deployment.close()
