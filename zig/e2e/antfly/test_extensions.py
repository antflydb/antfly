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

from __future__ import annotations

import json
import os
import signal
import subprocess
import tempfile
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    _data_command,
    _metadata_command,
    _read_log_tail,
    _standalone_stateful_command,
    antfly_public_api_url,
    maybe_preserve_tempdir,
    wait_for_server,
)
from helpers import start_http_server, wait_until
from port_reservations import LoopbackPortReservations

pytestmark = pytest.mark.slow

RECORDS_VERSION = "0.0.1"
RECORDS_PACKAGE_STORE = REPO_ROOT / "e2e" / "fixtures" / "extensions"
RECORDS_GRANTS = [
    {"name": "db:read", "scope": "records"},
    {"name": "db:write", "scope": "records"},
    {"name": "ai:embed", "scope": "records"},
    {"name": "mcp:tool", "scope": "records"},
]


class _ExtensionProcess:
    def __init__(
        self, binary: str, mode: str, package_store: Path = RECORDS_PACKAGE_STORE
    ):
        self.binary = binary
        self.mode = mode
        self.host = "127.0.0.1"
        self.package_store = package_store
        if (
            package_store == RECORDS_PACKAGE_STORE
            and not (package_store / "records" / "extension.json").exists()
        ):
            raise RuntimeError(
                f"records extension package not found under {self.package_store}"
            )
        if mode not in {"standalone", "distributed"}:
            raise ValueError(mode)

        with ExitStack() as setup:
            self.tempdir = tempfile.TemporaryDirectory(
                prefix=f"antfly-zig-extensions-{mode}-"
            )
            setup.callback(self.tempdir.cleanup)
            self.root = Path(self.tempdir.name)
            self.port_reservations = LoopbackPortReservations(self.host)
            setup.callback(self.port_reservations.close)
            self.public_port = self.port_reservations.reserve()
            self.metadata_raft_port: int | None = None
            self.metadata_admin_port: int | None = None
            self.data_raft_port: int | None = None
            if mode == "distributed":
                (
                    self.metadata_raft_port,
                    self.metadata_admin_port,
                    self.data_raft_port,
                ) = self.port_reservations.reserve_many(3)
            self.url = f"http://{self.host}:{self.public_port}"
            self.api_url = antfly_public_api_url(self.url, binary=binary)
            self.metadata_admin_url = (
                f"http://{self.host}:{self.metadata_admin_port}"
                if self.metadata_admin_port is not None
                else None
            )

            self.standalone_log_path = self.root / "standalone.log"
            self.metadata_log_path = self.root / "metadata.log"
            self.data_log_path = self.root / "data.log"
            self.standalone_log_file = setup.enter_context(
                self.standalone_log_path.open("w")
            )
            self.metadata_log_file = setup.enter_context(
                self.metadata_log_path.open("w")
            )
            self.data_log_file = setup.enter_context(self.data_log_path.open("w"))
            self.standalone_proc: subprocess.Popen[str] | None = None
            self.metadata_proc: subprocess.Popen[str] | None = None
            self.data_proc: subprocess.Popen[str] | None = None
            setup.pop_all()

        try:
            if mode == "standalone":
                self._start_standalone()
            else:
                self._start_distributed()
        except BaseException:
            self.stop()
            raise

    def _start_standalone(self) -> None:
        env = self._server_env()
        command = _standalone_stateful_command(
            self.binary,
            host=self.host,
            port=self.public_port,
            root=self.root,
        )
        command.extend(["--extension-package-store", str(self.package_store)])
        self.standalone_proc = self.port_reservations.handoff_to(
            (self.public_port,),
            lambda: subprocess.Popen(
                command,
                stdout=self.standalone_log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
                env=env,
            ),
        )
        if not wait_for_server(self.api_url):
            raise RuntimeError(
                f"standalone extension server failed to start\n{self.debug_logs()}"
            )

    def _start_distributed(self) -> None:
        assert self.metadata_raft_port is not None
        assert self.metadata_admin_port is not None
        assert self.metadata_admin_url is not None
        assert self.data_raft_port is not None
        env = self._server_env()
        metadata_command = _metadata_command(
            self.binary,
            host=self.host,
            raft_port=self.metadata_raft_port,
            admin_port=self.metadata_admin_port,
            root=self.root,
        )
        metadata_command.extend(["--extension-package-store", str(self.package_store)])
        self.metadata_proc = self.port_reservations.handoff_to(
            (self.metadata_raft_port, self.metadata_admin_port),
            lambda: subprocess.Popen(
                metadata_command,
                stdout=self.metadata_log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
                env=env,
            ),
        )
        if not wait_for_server(self.metadata_admin_url, path="/metadata/v1/status"):
            raise RuntimeError(
                f"metadata extension server failed to start\n{self.debug_logs()}"
            )

        data_command = _data_command(
            self.binary,
            host=self.host,
            port=self.public_port,
            raft_port=self.data_raft_port,
            metadata_admin_base_uri=self.metadata_admin_url,
            root=self.root,
        )
        self.data_proc = self.port_reservations.handoff_to(
            (self.public_port, self.data_raft_port),
            lambda: subprocess.Popen(
                data_command,
                stdout=self.data_log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
                env=env,
            ),
        )
        if not wait_for_server(self.api_url):
            raise RuntimeError(
                f"data extension server failed to start\n{self.debug_logs()}"
            )

    def _server_env(self) -> dict[str, str]:
        env = os.environ.copy()
        env["ANTFLY_EXTENSION_PACKAGE_STORE"] = str(self.package_store)
        return env

    def debug_logs(self) -> str:
        for handle in (
            self.standalone_log_file,
            self.metadata_log_file,
            self.data_log_file,
        ):
            handle.flush()
        return (
            f"[standalone]\n{_read_log_tail(self.standalone_log_path)}\n"
            f"[metadata]\n{_read_log_tail(self.metadata_log_path)}\n"
            f"[data]\n{_read_log_tail(self.data_log_path)}"
        )

    def stop(self, *, test_failed: bool = False) -> None:
        if test_failed:
            for name, proc in (
                ("standalone", self.standalone_proc),
                ("metadata", self.metadata_proc),
                ("data", self.data_proc),
            ):
                if proc is not None:
                    print(f"extension {name} process exit={proc.poll()}")
            print(self.debug_logs())
        self.port_reservations.close()
        for proc in (self.data_proc, self.metadata_proc, self.standalone_proc):
            if proc is not None and proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        self.data_proc = None
        self.metadata_proc = None
        self.standalone_proc = None
        for handle in (
            self.standalone_log_file,
            self.metadata_log_file,
            self.data_log_file,
        ):
            if not handle.closed:
                handle.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()


def _extension_binary() -> str:
    binary = (
        Path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
        .expanduser()
        .resolve()
    )
    if binary.name != "antfly":
        pytest.skip("extension e2e requires the unified antfly binary")
    if not binary.exists():
        pytest.skip(f"antfly binary not built: {binary}")

    return str(binary)


@pytest.fixture(params=["standalone", "distributed"])
def extension_server(request) -> _ExtensionProcess:
    server = _ExtensionProcess(_extension_binary(), request.param)
    try:
        yield server
    finally:
        report = getattr(request.node, "rep_call", None)
        server.stop(test_failed=report is not None and report.failed)


def _check_response(response: requests.Response) -> Any:
    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        raise AssertionError(
            f"{response.request.method} {response.url} failed: {response.text}"
        ) from exc
    if not response.content:
        return {}
    return response.json()


def test_extension_package_routes_match_standalone_and_distributed(
    extension_server: _ExtensionProcess,
) -> None:
    _assert_extension_package_routes(extension_server)


@pytest.fixture
def cohere_endpoint(monkeypatch):
    class Cohere(BaseHTTPRequestHandler):
        def do_POST(self):
            batch = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            vectors = [[1, 0, 0] for _ in batch["texts"]]
            body = json.dumps({"embeddings": {"float": vectors}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Cohere) as provider:
        thread = start_http_server(provider)
        try:
            monkeypatch.setenv("COHERE_API_KEY", "test")
            monkeypatch.setenv(
                "COHERE_BASE_URL", f"http://127.0.0.1:{provider.server_port}"
            )
            yield f"http://127.0.0.1:{provider.server_port}/v2"
        finally:
            provider.shutdown()
            thread.join()


def _write_table_package(store: Path, name: str, objects: list[dict]) -> None:
    directory = store / name
    directory.mkdir()
    (directory / "extension.json").write_text(
        json.dumps(
            {
                "name": name,
                "version": "1.0.0",
                "digest": f"sha256:{name}",
                "install": {"scopes_supported": ["table"], "objects": objects},
            }
        )
    )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("legacy", [True, False], ids=["fixed", "nested"])
def test_cohere_index_admission(tmp_path: Path, cohere_endpoint, legacy: bool) -> None:
    roles = {
        "query_input_type": "classification",
        "document_input_type": "search_document",
    }
    config = {
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "cohere",
            "model": "embed-v4.0",
            **({"input_type": "classification"} if legacy else {"retrieval": roles}),
        },
    }
    _write_table_package(
        tmp_path,
        "rolecheck",
        [{"kind": "index", "name": "packaged", "config_json": json.dumps(config)}],
    )
    server = _ExtensionProcess(
        _extension_binary(), "standalone", package_store=tmp_path
    )
    try:
        table_url = f"{server.api_url}/tables/docs"
        _check_response(requests.post(table_url, json={"num_shards": 1}, timeout=30))
        direct = requests.post(f"{table_url}/indexes/direct", json=config, timeout=30)
        endpoint = f"{server.url}/extensions/v1/installed/rolecheck"
        install = requests.post(
            endpoint,
            json={
                "version": "1.0.0",
                "scope": {"kind": "table", "table_name": "docs"},
                "grants": [],
            },
            timeout=30,
        )
        if legacy:
            assert direct.status_code == 400, direct.text
            assert install.status_code == 400, install.text
            assert requests.get(endpoint, timeout=10).status_code == 404
        else:
            _check_response(direct)
            _check_response(install)
            members = _check_response(requests.get(f"{endpoint}/objects", timeout=10))
            assert [member["object_name"] for member in members] == ["packaged"]
            assert (
                json.loads(members[0]["owner_metadata_json"])["embedder"]["retrieval"]
                == roles
            )
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("mode", ["standalone", "distributed"])
def test_packaged_embedding_producer_identity(
    tmp_path: Path, cohere_endpoint: str, mode: str
) -> None:
    roles = {
        "query_input_type": "search_query",
        "document_input_type": "search_document",
    }
    identity = {
        "version": 2,
        "provider": "cohere",
        "model": "embed-v4.0",
        "endpoint": cohere_endpoint,
        "region": "",
        "request_format": "",
        "sparse": False,
        "input_type": "",
        "truncate": "",
        **roles,
    }
    owner = {
        "type": "embeddings",
        "dimension": 3,
        "field": "body",
        "embedding_name": "dense",
        "embedder": {"provider": "cohere", "model": "embed-v4.0", "retrieval": roles},
        "semantic_producer": json.dumps(identity),
    }
    producers = {
        "pinned": json.dumps(identity),
        "malformed": json.dumps({**identity, "sparse": "false"}),
        "executable": json.dumps(
            {
                "provider": "cohere",
                "model": "embed-v4.0",
                "input_type": "classification",
            }
        ),
    }
    if mode == "distributed":
        # The distributed lifecycle also validates the pin against the table's executable owner.
        producers["mismatch"] = json.dumps(
            {**identity, "query_input_type": "clustering"}
        )
    for name, producer in producers.items():
        enrichment = {
            "name": "dense",
            "kind": "embedding",
            "field": "body",
            "expected_dims": 3,
            "producer_json": producer,
        }
        _write_table_package(
            tmp_path,
            name,
            [
                {"kind": "index", "name": "vectors", "config_json": json.dumps(owner)},
                {
                    "kind": "enrichment",
                    "name": "dense",
                    "config_json": json.dumps(enrichment),
                },
            ],
        )
    server = _ExtensionProcess(_extension_binary(), mode, package_store=tmp_path)
    try:
        for name in producers:
            _check_response(
                requests.post(
                    f"{server.api_url}/tables/{name}",
                    json={"num_shards": 1},
                    timeout=30,
                )
            )
            endpoint = f"{server.url}/extensions/v1/installed/{name}"
            installed = requests.post(
                endpoint,
                json={
                    "version": "1.0.0",
                    "scope": {"kind": "table", "table_name": name},
                    "grants": [],
                },
                timeout=30,
            )
            if name == "pinned":
                _check_response(installed)
                members = _check_response(
                    requests.get(f"{endpoint}/objects", timeout=10)
                )
                dense = next(m for m in members if m["object_name"] == "dense")
                assert (
                    json.loads(
                        json.loads(dense["owner_metadata_json"])["producer_json"]
                    )
                    == identity
                )
            else:
                assert installed.status_code == 400, (name, installed.text)
                assert requests.get(endpoint, timeout=10).status_code == 404
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_extension_records_wasm_runtime_required() -> None:
    if not os.environ.get("ANTFLY_WASMTIME_LIB"):
        pytest.skip(
            "set ANTFLY_WASMTIME_LIB to run the required Wasmtime extension runtime e2e"
        )
    server = _ExtensionProcess(_extension_binary(), "standalone")
    try:
        _assert_extension_package_routes(server)
    finally:
        server.stop()


def test_extension_table_binding_rejects_rename_and_name_reuse(
    extension_server: _ExtensionProcess,
) -> None:
    if not os.environ.get("ANTFLY_WASMTIME_LIB"):
        pytest.skip("set ANTFLY_WASMTIME_LIB to exercise extension host calls")
    server = extension_server
    session = requests.Session()

    def request(method: str, path: str, body=None):
        return _check_response(
            session.request(method, server.url + path, json=body, timeout=30)
        )

    wait_until(
        lambda: any(
            package["name"] == "records"
            for package in request("GET", "/extensions/v1/packages")
        ),
        timeout_s=10.0,
        interval_s=0.25,
    )
    api = server.api_url.removeprefix(server.url)
    table = "extension_binding_original"
    renamed = "extension_binding_archived"
    request("POST", f"{api}/tables/{table}", {"num_shards": 1})
    request(
        "POST",
        "/extensions/v1/installed/records",
        {
            "version": RECORDS_VERSION,
            "scope": {"kind": "table", "table_name": table},
            "grants": RECORDS_GRANTS,
        },
    )
    members = request("GET", "/extensions/v1/installed/records/objects")
    endpoint = "/mcp/v1/extensions/records"
    initialized = session.post(
        server.url + endpoint,
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        timeout=10,
    )
    _check_response(initialized)
    session.headers["Mcp-Session-Id"] = initialized.headers["Mcp-Session-Id"]

    def invoke(name: str, arguments: dict):
        return request(
            "POST",
            endpoint,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
        )["result"]

    def assert_binding_error(name: str, arguments: dict) -> None:
        result = invoke(name, arguments)
        assert result["isError"], result
        assert result["content"][0]["text"] == (
            "extension table binding is no longer current"
        )

    assert not invoke("store_record", {"content": "original record"})["isError"]
    request(
        "POST",
        f"{api}/databases/default/namespaces/public/tables/{table}/rename",
        {"name": renamed},
    )
    # Renaming must fail closed under the old public authorization scope, even
    # when the guest itself claims that a failed host write succeeded.
    assert_binding_error("store_record", {"content": "after rename"})
    assert_binding_error("list_records", {"limit": 5})
    request("POST", f"{api}/tables/{table}", {"num_shards": 1})
    request(
        "POST",
        f"{api}/tables/{table}/batch",
        {
            "inserts": {"replacement": {"content": "replacement data"}},
            "sync_level": "full_index",
        },
    )
    request(
        "POST",
        "/extensions/v1/installed/records/update",
        {"target_version": RECORDS_VERSION},
    )
    assert_binding_error("store_record", {"content": "wrong table"})
    assert_binding_error("list_records", {"limit": 5})
    assert members == request("GET", "/extensions/v1/installed/records/objects")
    replacement = request("POST", f"{api}/tables/{table}/query", {"limit": 10})
    original = request("POST", f"{api}/tables/{renamed}/query", {"limit": 10})
    replacement_hits = replacement["responses"][0]["hits"]["hits"]
    original_hits = original["responses"][0]["hits"]["hits"]
    assert [hit["_id"] for hit in replacement_hits] == ["replacement"]
    assert len(original_hits) == 1
    assert original_hits[0]["_source"]["content"] == "original record"


def _assert_extension_package_routes(extension_server: _ExtensionProcess) -> None:
    _exercise_extension_package_routes(
        extension_server.url,
        extension_server.api_url,
        extension_server.mode,
        extension_server.debug_logs,
    )


def _exercise_extension_package_routes(base_url, api_url, mode, debug_logs):
    session = requests.Session()

    root = _check_response(session.get(f"{base_url}/extensions/v1", timeout=10))
    assert root == {
        "packages": "/extensions/v1/packages",
        "installed": "/extensions/v1/installed",
    }

    def projected_packages() -> list[dict[str, Any]] | None:
        packages = _check_response(
            session.get(f"{base_url}/extensions/v1/packages", timeout=10)
        )
        if any(package.get("name") == "records" for package in packages):
            return packages
        return None

    packages = wait_until(projected_packages, timeout_s=10.0, interval_s=0.25)
    assert packages is not None, f"records package was not projected\n{debug_logs()}"
    records_package = next(
        package for package in packages if package["name"] == "records"
    )
    assert records_package["version"] == RECORDS_VERSION
    assert records_package["artifacts"][0]["kind"] == "wasm"

    dry_run = _check_response(
        session.post(
            f"{base_url}/extensions/v1/installed/records",
            json={
                "version": RECORDS_VERSION,
                "scope": {"kind": "cluster"},
                "dry_run": True,
            },
            timeout=10,
        )
    )
    assert dry_run["name"] == "records"
    assert dry_run["package_version"] == RECORDS_VERSION
    assert dry_run["scope"]["kind"] == "cluster"

    installed_after_dry_run = _check_response(
        session.get(f"{base_url}/extensions/v1/installed", timeout=10)
    )
    assert all(
        extension.get("name") != "records" for extension in installed_after_dry_run
    )

    table_name = f"records_records_{mode}"
    created_table = _check_response(
        session.post(
            f"{api_url}/tables/{table_name}",
            json={"num_shards": 1},
            timeout=30,
        )
    )
    assert created_table["name"] == table_name

    installed = _check_response(
        session.post(
            f"{base_url}/extensions/v1/installed/records",
            json={
                "version": RECORDS_VERSION,
                "scope": {"kind": "table", "table_name": table_name},
                "grants": RECORDS_GRANTS,
            },
            timeout=10,
        )
    )
    assert installed["name"] == "records"
    assert installed["package_version"] == RECORDS_VERSION
    assert installed["scope"] == {"kind": "table", "table_name": table_name}
    assert isinstance(installed["installed_at_epoch_ms"], int)
    assert installed["installed_at_epoch_ms"] > 1_700_000_000_000

    objects = _check_response(
        session.get(f"{base_url}/extensions/v1/installed/records/objects", timeout=10)
    )
    object_kinds = {(obj["object_kind"], obj["object_name"]) for obj in objects}
    assert ("data_shape", "record_record") in object_kinds
    assert ("generated_artifact", "record_embedding") in object_kinds
    assert ("skill", "record") in object_kinds
    assert ("mcp_tool", "store_record") in object_kinds
    assert ("mcp_tool", "search_records") in object_kinds
    assert ("mcp_tool", "list_records") in object_kinds

    old_mcp_route = session.get(f"{base_url}/mcp/extensions/records", timeout=10)
    assert old_mcp_route.status_code == 404

    mcp_endpoint = f"{base_url}/mcp/v1/extensions/records"
    initialize = session.post(
        mcp_endpoint,
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        timeout=10,
    )
    init_response = _check_response(initialize)
    assert init_response["jsonrpc"] == "2.0"
    mcp_session_id = initialize.headers["Mcp-Session-Id"]

    tools = _check_response(
        session.post(
            mcp_endpoint,
            headers={"Mcp-Session-Id": mcp_session_id},
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            timeout=10,
        )
    )
    tool_names = {tool["name"] for tool in tools["result"]["tools"]}
    assert {"store_record", "search_records", "list_records"}.issubset(tool_names)
    assert "create_table" not in tool_names

    if not os.environ.get("ANTFLY_WASMTIME_LIB"):
        return

    store = _check_response(
        session.post(
            mcp_endpoint,
            headers={"Mcp-Session-Id": mcp_session_id},
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "store_record",
                    "arguments": {
                        "content": "Extension runtimes should be executable",
                        "project": "antfly",
                        "visibility": "team",
                    },
                },
            },
            timeout=10,
        )
    )
    assert store["result"]["isError"] is False, store
    assert store["result"]["structuredContent"]["ok"] is True
    assert store["result"]["structuredContent"]["tool"] == "store_record"
    assert store["result"]["structuredContent"]["status"] == "stored"
    assert (
        "db.write(record_record)" in store["result"]["structuredContent"]["host_calls"]
    )
    assert "ai.embed(content)" in store["result"]["structuredContent"]["host_calls"]
    assert (
        store["result"]["structuredContent"]["host_results"]["embedding_dimensions"]
        == 8
    )
    assert (
        store["result"]["structuredContent"]["host_results"]["write"]["inserted"] == 1
    )

    search = _check_response(
        session.post(
            mcp_endpoint,
            headers={"Mcp-Session-Id": mcp_session_id},
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "search_records",
                    "arguments": {"query": "extension runtime", "limit": 5},
                },
            },
            timeout=10,
        )
    )
    assert search["result"]["isError"] is False
    assert search["result"]["structuredContent"]["tool"] == "search_records"
    assert search["result"]["structuredContent"]["query"] == "extension runtime"
    assert search["result"]["structuredContent"]["limit"] == 5
    assert "Extension runtimes should be executable" in json.dumps(
        search["result"]["structuredContent"]["host_results"]["rows"]
    )

    listed = _check_response(
        session.post(
            mcp_endpoint,
            headers={"Mcp-Session-Id": mcp_session_id},
            json={
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "list_records", "arguments": {"limit": 5}},
            },
            timeout=10,
        )
    )
    assert listed["result"]["isError"] is False
    assert "Extension runtimes should be executable" in json.dumps(
        listed["result"]["structuredContent"]["host_results"]["rows"]
    )

    missing_query = _check_response(
        session.post(
            mcp_endpoint,
            headers={"Mcp-Session-Id": mcp_session_id},
            json={
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {"name": "search_records", "arguments": {}},
            },
            timeout=10,
        )
    )
    assert missing_query["result"]["isError"] is True
    assert (
        missing_query["result"]["structuredContent"]["error"]["code"]
        == "invalid_request"
    )
