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

"""Offline damage injection against disposable directory-backed stores."""

import os
import struct
import subprocess
from pathlib import Path

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    find_free_port,
    resolve_binary_path,
)
from helpers import wait_until
from test_auth import StandaloneAuthServer

pytestmark = pytest.mark.e2e_resource("antfly_process")


@pytest.fixture
def binary():
    path = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(path).is_file():
        pytest.skip(f"Antfly binary not found: {path}")
    return path


def doctor(binary, root, *, success):
    before = {
        path.relative_to(root): (path.lstat().st_size, path.lstat().st_mtime_ns)
        for path in root.rglob("*")
    }
    result = subprocess.run(
        [binary, "doctor", "--data-dir", root],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == (0 if success else 1), result.stderr
    assert before == {
        path.relative_to(root): (path.lstat().st_size, path.lstat().st_mtime_ns)
        for path in root.rglob("*")
    }
    return result.stderr


def test_doctor_rejects_empty_or_missing_directory(binary, tmp_path):
    doctor(binary, tmp_path, success=False)
    missing = tmp_path / "missing"
    doctor(binary, missing, success=False)
    assert not missing.exists()


def test_auth_manifest_failure_preserves_cause(binary):
    server = StandaloneAuthServer(binary, "127.0.0.1", find_free_port())
    try:
        server.proc.terminate()
        server.proc.wait(timeout=30)
        descriptor = server.root / "metadata/auth/manifest.bin"
        raw = descriptor.read_bytes()
        assert raw.startswith(b"ALSMSET1")
        hidden = descriptor.rename(descriptor.with_suffix(".hidden"))
        assert "sibling manifest.bin" in doctor(binary, server.root, success=False)
        hidden.rename(descriptor)
        # A dangling next link looks like the end of the journal to a
        # reader that follows symlinks. A FIFO could block indefinitely.
        segment = struct.unpack_from("<Q", raw, 16)[0]
        link = descriptor.with_name(f"manifest-{segment}.next")
        link.symlink_to("absent")
        assert "expected regular file" in doctor(binary, server.root, success=False)
        link.unlink()
        if hasattr(os, "mkfifo"):
            os.mkfifo(link)
            assert "expected regular file" in doctor(binary, server.root, success=False)
            link.unlink()
        link.write_bytes(bytes(64))
        report = doctor(binary, server.root, success=False)
        assert "segment_link" in report and "InvalidManifest" in report
        link.unlink()
        descriptor.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
        report = doctor(binary, server.root, success=False)
        assert "metadata/auth" in report and "descriptor_checksum" in report
        result = subprocess.run(
            server.command,
            cwd=server.root,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 1
        assert "metadata/auth" in result.stderr
        assert "descriptor_checksum" in result.stderr
        assert "error.InvalidManifest" in result.stderr
        assert "StorageKernelFailure" not in result.stderr
    finally:
        server.stop()


def test_missing_table_checkpoint_degrades_readiness(binary):
    server = StandaloneAntflyServer(binary, "127.0.0.1", find_free_port(), metrics=True)

    def probes_return(expected):
        try:
            return all(
                requests.get(url + "/readyz", timeout=5).status_code == expected
                and requests.get(url + "/healthz", timeout=5).status_code == 200
                for url in (server.url, server.health_url)
            )
        except requests.RequestException:
            return False

    try:
        table = server.api_url + "/tables/demo"
        requests.post(table, json={"num_shards": 1}, timeout=30).raise_for_status()
        requests.post(
            table + "/batch", json={"inserts": {"abc": {"message": "hi"}}}, timeout=30
        ).raise_for_status()
        server.pause()
        doctor(binary, server.root, success=True)
        (descriptor,) = server.replica_root.glob("group-*/table-db/manifest.bin")
        checkpoint_id = struct.unpack_from("<Q", descriptor.read_bytes(), 8)[0]
        checkpoint = descriptor.with_name(f"manifest-{checkpoint_id}.checkpoint")
        hidden = checkpoint.rename(checkpoint.with_suffix(".hidden"))
        report = doctor(binary, server.root, success=False)
        assert checkpoint.name in report and "FileNotFound" in report
        server.resume()
        assert wait_until(lambda: probes_return(503), timeout_s=15, interval_s=0.2), (
            server.debug_logs()
        )
        status = requests.get(server.api_url + "/status", timeout=5).json()
        assert status["health"] == "degraded", status
        assert checkpoint.name in server.debug_logs()
        body = {"query": {"match_all": {}}}
        response = requests.post(table + "/query", json=body, timeout=10)
        assert response.status_code == 500, response.text
        assert response.json()["code"] == "table_storage_unreadable"
        # Simulate the original immutable checkpoint becoming visible again.
        # The retry must reopen this shard and recover without a process restart.
        hidden.rename(checkpoint)
        assert wait_until(
            lambda: probes_return(200),
            timeout_s=30,
            interval_s=0.2,
        ), server.debug_logs()
        response = requests.post(table + "/query", json=body, timeout=10)
        assert response.json()["responses"][0]["hits"]["total"]["value"] == 1
    finally:
        server.stop()
