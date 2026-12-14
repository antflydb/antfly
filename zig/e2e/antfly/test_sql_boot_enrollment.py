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

"""Exercise standalone SQL boot controls across a real ML-DSA enrollment."""

import json
import os
import re
import signal
import subprocess
import time

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    resolve_binary_path,
)


def _close_cleanly(server):
    process = server.proc
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=30) == 0, server.debug_logs()
    server.pause()


def _metadata_runs(server):
    # Standalone's local catalog has no metadata admin listener. Inspect only
    # the stopped, single-root fixture to obtain its public cluster identity.
    assert server.proc is None
    for path in (server.root / "metadata").rglob("*.tbl"):
        yield path.read_bytes()


@pytest.mark.e2e_resource("antfly_process")
def test_sql_boot_preserves_enrolled_verifier_across_restart_and_crash():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def sql(statement):
        deadline = time.monotonic() + 30
        while True:
            response = requests.post(
                server.api_url + "/sql",
                json={"statement": statement},
                auth=auth,
                timeout=30,
            )
            result = response.json()
            if (
                statement.startswith("SELECT ")
                and response.status_code == 503
                and result.get("code") in {"40001", "53300", "55000"}
                and time.monotonic() < deadline
            ):
                time.sleep(0.1)
                continue
            assert response.status_code in (200, 202), (
                statement,
                result,
                server.debug_logs(),
            )
            return result

    try:
        sql("CREATE UNLOGGED TABLE legacy_image (id BIGINT PRIMARY KEY)")
        sql("INSERT INTO legacy_image VALUES (5)")
        _close_cleanly(server)
        incarnations = {
            match.decode()
            for run in _metadata_runs(server)
            for match in re.findall(
                rb'"metadata_incarnation":"([a-f0-9]{32})","node_id":1,"store_id":1,',
                run,
            )
        }
        (incarnation,) = incarnations
        proof = json.loads(
            subprocess.check_output(
                [
                    binary,
                    "internal",
                    "store-root",
                    "prepare-pq-enrollment",
                    "--replica-root-dir",
                    str(server.replica_root),
                    "--metadata-incarnation",
                    incarnation,
                    "--node-id",
                    "1",
                    "--store-id",
                    "1",
                ],
                timeout=15,
            )
        )
        assert proof["identity"]["pq_key_id"]
        server.resume()
        assert sql("SELECT id FROM legacy_image")["rows"] == [["5"]]
        enrolled = requests.post(
            server.api_url + "/store-roots/enroll", json=proof, auth=auth, timeout=15
        )
        enrolled.raise_for_status()
        assert enrolled.json() == proof["identity"]
        sql("CREATE UNLOGGED TABLE hybrid_image (id BIGINT PRIMARY KEY)")
        sql("INSERT INTO hybrid_image VALUES (6)")
        _close_cleanly(server)

        server.resume()
        # Confirm the exact administrator pin survived the new reporter.
        status = requests.post(
            server.api_url + "/store-roots/enrollment-status",
            json=proof["identity"],
            auth=auth,
            timeout=15,
        )
        status.raise_for_status()
        assert status.json() == proof["identity"]
        assert sql("SELECT id FROM legacy_image")["rows"] == [["5"]]
        assert sql("SELECT id FROM hybrid_image")["rows"] == [["6"]]
        server.pause(crash=True)
        server.resume()
        assert sql("SELECT id FROM legacy_image")["rows"] == []
        assert sql("SELECT id FROM hybrid_image")["rows"] == []

        # A new physical root must not inherit the retained enrollment.
        _close_cleanly(server)
        replacement = StandaloneAntflyServer(binary, "127.0.0.1", 0)
        try:
            _close_cleanly(replacement)
            server.replica_root.rename(server.root / "original-replicas")
            replacement.replica_root.rename(server.replica_root)
        finally:
            replacement.stop()
        with pytest.raises(RuntimeError, match="StoreRootEnrollmentChanged"):
            server.resume()
    finally:
        server.stop()
