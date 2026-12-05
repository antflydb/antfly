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

"""Policy automation across a metadata node and a data node.

An operator installs a shadow policy on the metadata leader. The data node
receives it through the evidence exchange. Shadow evidence reported for the
data node clears the promotion gate. The leader promotes the policy, and the
data node then runs it as the active policy. Evidence from a node the catalog
does not know is refused.
"""

from __future__ import annotations

import hashlib
import json
import os
import signal
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    _metadata_command,
    _read_log_tail,
    antfly_public_api_url,
    internal_service_headers,
    maybe_preserve_tempdir,
    wait_for_server,
)
from port_reservations import LoopbackPortReservations
from test_distributed_status import _data_command

HOOK = "agent.model_tier"
POLICY_NAME = "cheap"
POLICY_SOURCE = "if s.spend_room_pct < 50 then s.chain_links - 1 else 0"
DATA_NODE_ID = 2
EVIDENCE_ROUTE = "/internal/v1/policies/evidence"

METADATA_CONFIG = {
    "agents": {
        "policy_automation": {
            "promotion": {
                "enabled": True,
                "interval_seconds": 10,
                "min_evaluations": 50,
                "max_disagreement_pct": 50,
                "min_nodes": 1,
            }
        }
    }
}


def policy_digest(name: str, source: str) -> str:
    """Mirrors policy_evidence.policyDigest."""
    return hashlib.sha256(f"{name}\0{source}".encode()).digest()[:8].hex()


def evidence_report(
    node: int, seq: int, evaluations: int, disagreements: int
) -> dict[str, Any]:
    return {
        "node": node,
        "seq": seq,
        "base": 0,
        "entries": [
            {
                "hook": HOOK,
                "policy": policy_digest(POLICY_NAME, POLICY_SOURCE),
                "shadow_evaluations": evaluations,
                "shadow_disagreements": disagreements,
                "shadow_violations": 0,
            }
        ],
    }


class PolicyCluster:
    def __init__(self, binary: str):
        self.binary = binary
        self.host = "127.0.0.1"
        with ExitStack() as setup:
            self.tempdir = tempfile.TemporaryDirectory(prefix="antfly-zig-policy-e2e-")
            setup.callback(self.tempdir.cleanup)
            self.root = Path(self.tempdir.name)
            self.port_reservations = LoopbackPortReservations(self.host)
            setup.callback(self.port_reservations.close)
            (
                self.metadata_port,
                self.metadata_admin_port,
                self.data_port,
                self.data_raft_port,
            ) = self.port_reservations.reserve_many(4)
            self.metadata_url = f"http://{self.host}:{self.metadata_admin_port}"
            self.data_url = f"http://{self.host}:{self.data_port}"
            self.data_api_url = antfly_public_api_url(self.data_url, binary=binary)
            self.config_path = self.root / "metadata-config.json"
            self.config_path.write_text(json.dumps(METADATA_CONFIG), encoding="utf-8")
            self.metadata_log_path = self.root / "metadata.log"
            self.data_log_path = self.root / "data.log"
            self.metadata_log = setup.enter_context(self.metadata_log_path.open("w"))
            self.data_log = setup.enter_context(self.data_log_path.open("w"))
            self.metadata_proc: subprocess.Popen[str] | None = None
            self.data_proc: subprocess.Popen[str] | None = None
            setup.pop_all()
        try:
            self._start()
        except BaseException:
            self.stop()
            raise

    def _start(self) -> None:
        metadata_command = _metadata_command(
            self.binary,
            host=self.host,
            raft_port=self.metadata_port,
            admin_port=self.metadata_admin_port,
            root=self.root,
        ) + ["--config", str(self.config_path)]
        self.metadata_proc = self.port_reservations.handoff_to(
            (self.metadata_port, self.metadata_admin_port),
            lambda: subprocess.Popen(
                metadata_command,
                stdout=self.metadata_log,
                stderr=subprocess.STDOUT,
                cwd=REPO_ROOT,
            ),
        )
        if not wait_for_server(self.metadata_url, path="/metadata/v1/status"):
            raise RuntimeError(f"Metadata server failed to start\n{self.debug_logs()}")

        data_command = _data_command(
            self.binary,
            host=self.host,
            port=self.data_port,
            raft_port=self.data_raft_port,
            metadata_admin_base_uri=self.metadata_url,
            root=self.root,
            node_id=DATA_NODE_ID,
            store_id=DATA_NODE_ID,
            store_role="data",
        )
        self.data_proc = self.port_reservations.handoff_to(
            (self.data_port, self.data_raft_port),
            lambda: subprocess.Popen(
                data_command,
                stdout=self.data_log,
                stderr=subprocess.STDOUT,
                cwd=REPO_ROOT,
            ),
        )
        if not wait_for_server(self.data_api_url):
            raise RuntimeError(f"Data node failed to start\n{self.debug_logs()}")

    def debug_logs(self) -> str:
        for handle in (self.metadata_log, self.data_log):
            handle.flush()
        return (
            f"[metadata]\n{_read_log_tail(self.metadata_log_path)}\n"
            f"[data]\n{_read_log_tail(self.data_log_path)}"
        )

    def hook(self, base_url: str) -> dict[str, Any]:
        response = requests.get(f"{base_url}/admin/v1/policies/hooks", timeout=10)
        response.raise_for_status()
        for hook in response.json()["hooks"]:
            if hook["name"] == HOOK:
                return hook
        raise AssertionError(f"hook {HOOK} not listed by {base_url}")

    def automation(self) -> dict[str, Any]:
        response = requests.get(
            f"{self.metadata_url}/admin/v1/policies/automation", timeout=10
        )
        response.raise_for_status()
        return response.json()

    def post_evidence(self, report: dict[str, Any]) -> requests.Response:
        return requests.post(
            f"{self.metadata_url}{EVIDENCE_ROUTE}",
            json=report,
            headers=internal_service_headers(),
            timeout=10,
        )

    def stop(self) -> None:
        self.port_reservations.close()
        for proc in (self.data_proc, self.metadata_proc):
            if proc is not None and proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        self.data_proc = None
        self.metadata_proc = None
        for handle in (self.data_log, self.metadata_log):
            if not handle.closed:
                handle.close()
        if not maybe_preserve_tempdir(self.tempdir):
            self.tempdir.cleanup()


@pytest.fixture
def policy_cluster() -> PolicyCluster:
    binary = os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
    resolved = Path(binary).expanduser().resolve()
    if resolved.name != "antfly":
        pytest.skip("policy automation e2e requires the antfly binary")
    if not resolved.exists():
        pytest.skip(f"antfly binary not built: {resolved}")
    cluster = PolicyCluster(str(resolved))
    try:
        yield cluster
    finally:
        cluster.stop()


def _wait(predicate, timeout: float, what: str, cluster: PolicyCluster, tick=None):
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        if tick is not None:
            tick()
        try:
            last = predicate()
        except requests.RequestException as err:
            last = err
        if last:
            return last
        time.sleep(0.5)
    raise AssertionError(
        f"timed out waiting for {what}: {last!r}\n{cluster.debug_logs()}"
    )


def test_shadow_policy_promotes_cluster_wide(policy_cluster: PolicyCluster) -> None:
    cluster = policy_cluster

    status = cluster.automation()
    assert status["leader"] is True
    assert status["promotion"]["enabled"] is True
    # Agent hooks may be promoted without an opt-in; storage hooks need one.
    listed = requests.get(f"{cluster.metadata_url}/admin/v1/policies/hooks", timeout=10)
    listed.raise_for_status()
    by_name = {h["name"]: h for h in listed.json()["hooks"]}
    assert by_name[HOOK]["automatic_promotion"] is True
    assert by_name[HOOK]["canary"] is True
    assert by_name["storage.split_shard"]["automatic_promotion"] is False

    install = requests.put(
        f"{cluster.metadata_url}/admin/v1/policies/hooks/{HOOK}/shadow",
        json={"name": POLICY_NAME, "source": POLICY_SOURCE},
        timeout=10,
    )
    assert install.status_code == 200, install.text
    assert install.json()["status"] == "ok"

    # The data node takes the committed rows from the leader's evidence reply.
    _wait(
        lambda: (
            (cluster.hook(cluster.data_url).get("shadow") or {}).get("name")
            == POLICY_NAME
        ),
        60,
        "the data node to receive the shadow policy",
        cluster,
    )
    assert cluster.hook(cluster.data_url).get("active") is None

    # Evidence from a node the catalog does not know is refused.
    stranger = cluster.post_evidence(evidence_report(9_999, 1, 1_000, 0))
    assert stranger.status_code == 403, stranger.text

    # Report traffic for the data node. Its own exchange replaces this copy
    # with its real (idle) counters every 15 s, so keep reporting until the
    # gate, which runs every 10 s, has judged the policy.
    seq = 1 << 40

    def report() -> None:
        nonlocal seq
        seq += 1
        response = cluster.post_evidence(evidence_report(DATA_NODE_ID, seq, 200, 20))
        assert response.status_code == 200, response.text
        assert response.json()["accepted"] is True

    def promoted() -> dict[str, Any] | None:
        for decision in cluster.automation()["decisions"]:
            if (
                decision["hook"] == HOOK
                and decision["action"] == "promote"
                and decision["outcome"] == "done"
            ):
                return decision
        return None

    decision = _wait(
        promoted, 90, "the promotion gate to promote", cluster, tick=report
    )
    assert decision["policy"] == POLICY_NAME

    leader_hook = cluster.hook(cluster.metadata_url)
    assert leader_hook["active"]["name"] == POLICY_NAME
    assert leader_hook.get("shadow") is None

    # Every node runs the promoted policy.
    _wait(
        lambda: (
            (cluster.hook(cluster.data_url).get("active") or {}).get("name")
            == POLICY_NAME
        ),
        60,
        "the data node to run the promoted policy",
        cluster,
    )
    assert cluster.hook(cluster.data_url).get("shadow") is None
