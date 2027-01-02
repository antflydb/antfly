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

"""Hot-standby HA E2E tests for the supported Zig standalone runtime."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import zlib
from concurrent.futures import Future
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    _read_log_tail,
    _standalone_stateful_command,
    lookup_key_path,
    maybe_preserve_tempdir,
    resolve_binary_path,
    wait_for_listener,
    wait_for_server,
)
import retained_statement_qualification as statements
from port_reservations import LoopbackPortReservations
from recovery_files import BLOCK, assert_same_contents, file_sha256
from replication_recovery_workload import (
    DELETED_KEYS,
    INITIAL_ROWS,
    RECOVERY_SCHEMA,
    UPDATED_ROWS,
    assert_recovered_workload,
    assert_recovery_index,
    assert_strong_document_reads_unavailable,
    assert_workload_state,
    create_recovery_index,
    read_recovery_sql,
    establish_recovery_prefix,
)
from test_auth import (
    AUTH_BOOTSTRAP_PASSWORD,
    AuthApi,
    _wait_for_admin_auth,
    _wait_until,
)
from test_context_sources import (
    _enrichment,
    _statement,
    echo_generator as echo_generator_fixture,
)
from test_context_sources_auth import (
    _as,
    _assert_query_withheld,
    _assert_revoked_stream,
    _check_compacted_answer,
    _create_user,
    _record_revocation,
    _withdraw_embedding_key,
)

echo_generator = echo_generator_fixture

HA_ADMIN_ROOT = "/admin/v1/standby"
# Served as an alias for one minor release; see zig/HOT_STANDBY.md "Naming".
HA_LEGACY_ADMIN_ROOT = "/admin/v1/ha"
DB_API_ROOT = "/db/v1"
HA_BACKUP_MAGIC = b"AFHABKP\n"
HA_BACKUP_HEADER_SIZE = 96
HA_BACKUP_ENTRY_HEADER_SIZE = 28
HA_BACKUP_FORMAT_VERSION = 1
HA_BACKUP_FILE_KIND_METADATA = 3
HA_TRANSITION_BUSY_BODY = b"HAStateTransitionBusy"
HA_TRANSITION_RETRY_TIMEOUT_S = 20.0
HA_TRANSITION_RETRY_INTERVAL_S = 0.1
# Exercise identities outside the signed range on every capture and replication run.
HA_TEST_CLUSTER_ID = (1 << 63) + 100

pytestmark = pytest.mark.ha_standby


def _is_ha_transition_busy(response: requests.Response) -> bool:
    return response.status_code == 503 and response.content == HA_TRANSITION_BUSY_BODY


def _is_ha_post_not_admitted(path: str, response: requests.Response) -> bool:
    # These exact errors precede route dispatch or capture's backup_start.
    # A capture can otherwise have committed even when its reply is lost: never
    # infer replay safety from HTTP 503 alone or retry transport exceptions.
    return _is_ha_transition_busy(response) or (
        path == "/base-backups/capture"
        and response.status_code == 503
        and response.content == b"HASeedSnapshotRuntimeBusy"
    )


class HAStandaloneNode:
    def __init__(
        self,
        *,
        binary: str,
        root: Path,
        role: str,
        node_id: str,
        cluster_id: int,
        timeline_id: int,
        epoch: int,
        shard_id: int | None = None,
        table_id: int | None = None,
        upstream_url: str | None = None,
        slot_name: str | None = None,
        sync_standby_name: str | None = None,
        admin_token_env: str | None = None,
        admin_token: str | None = None,
        layout: str = "standby",
    ):
        self.binary = binary
        self.root = root
        self.role = role
        self.node_id = node_id
        # "standby" (default) exercises the canonical 0.3 on-disk layout;
        # "ha" exercises the pre-0.3 legacy layout the server migrates on
        # startup. See zig/HOT_STANDBY.md "Naming" (Data directory row) and
        # "Layout migration".
        self.layout = layout
        self.host = "127.0.0.1"
        with ExitStack() as setup:
            self.port_reservations = LoopbackPortReservations(self.host)
            setup.callback(self.port_reservations.close)
            self.port, self.health_port = self.port_reservations.reserve_many(2)
            self.url = f"http://{self.host}:{self.port}"
            self.log_path = self.root / f"{role}-{node_id}.log"
            self.log_file = setup.enter_context(self.log_path.open("a"))
            setup.pop_all()
        self.cluster_id = cluster_id
        self.shard_id = shard_id
        self.table_id = table_id
        self.timeline_id = timeline_id
        self.epoch = epoch
        self.upstream_url = upstream_url
        self.slot_name = slot_name
        self.sync_standby_name = sync_standby_name
        self.admin_token_env = admin_token_env
        self.admin_token = admin_token
        self.proc: subprocess.Popen[str] | None = None
        self.extra_runtime_args: list[str] = []
        self.metadata_keyring: Path | None = None

    @property
    def node_root(self) -> Path:
        return self.root / self.node_id

    @property
    def ha_root(self) -> Path:
        # See zig/HOT_STANDBY.md "Naming" (Data directory row): the on-disk
        # tree moved from <node>/ha/ to <node>/standby/.
        return self.node_root / self.layout

    @property
    def catalog_path(self) -> Path:
        return self.node_root / "metadata" / "local-metadata.json"

    def capture_seed(self):
        generation = f"catalog-{time.time_ns()}"
        binding = {
            "topology_id": "e2e",
            "topology_generation": 1,
            "node_id": "standby-a",
            "target_pvc_name": "e2e-data",
            "target_pvc_uid": "e2e-data-uid",
        }
        # The server allows 30 seconds just for seed snapshot preflight.
        # Capture can commit before its reply, so a short transport timeout
        # cannot be recovered by issuing the POST again.
        captured = self.admin_post(
            "/base-backups/capture",
            {
                "slot_name": "catalog-inspection",
                "generation": generation,
                **binding,
            },
            timeout_s=60.0,
            request_timeout_s=60.0,
        )
        # Inspection does not create a standby. Release its retention slot so
        # later lag/reseed assertions observe only the test's actual replicas.
        self._check(
            self._request(
                "DELETE",
                f"{self.url}{HA_ADMIN_ROOT}/replication-slots/catalog-inspection",
                headers=self.admin_headers(),
                timeout=10,
            )
        )
        return captured, generation, binding

    def capture_catalog(self) -> dict[str, Any]:
        captured, _, _ = self.capture_seed()
        topology = json.loads(
            (Path(captured["content_root"]) / "TOPOLOGY.json").read_text()
        )
        return topology["catalog"]

    def start(
        self, *, enable_replication: bool = True, standalone_setup: bool = False
    ) -> None:
        self.node_root.mkdir(parents=True, exist_ok=True)
        extension_root = self.node_root / "extensions"
        extension_root.mkdir(exist_ok=True)
        command = _standalone_stateful_command(
            self.binary, host=self.host, port=self.port, root=self.node_root
        )
        command.extend(["--health", "true", "--health-port", str(self.health_port)])
        command.extend(["--extension-package-store", str(extension_root)])
        if standalone_setup:
            self._launch(command)
            return
        command.extend(
            ["--hot-standby-seed-capture-root", str(self.ha_root / "captures")]
        )
        if self.role == "primary":
            command.extend(
                [
                    "--hot-standby-primary-log",
                    str(self.ha_root / "primary.wal"),
                    "--hot-standby-primary-slots",
                    str(self.ha_root / "slots"),
                    "--hot-standby-primary-node-id",
                    self.node_id,
                ]
            )
        elif self.role == "standby":
            command.extend(
                [
                    "--hot-standby-log",
                    str(self.ha_root / "log.wal"),
                    "--hot-standby-progress",
                    str(self.ha_root / "progress.wal"),
                    "--hot-standby-node-id",
                    self.node_id,
                ]
            )
            if enable_replication and self.upstream_url is not None:
                command.extend(["--hot-standby-upstream-url", self.upstream_url])
            if enable_replication and self.slot_name is not None:
                command.extend(["--hot-standby-slot", self.slot_name])
        else:
            raise ValueError(f"unsupported HA role {self.role!r}")

        command.extend(
            [
                "--hot-standby-fence-wal",
                str(self.ha_root / "fence.wal"),
                "--hot-standby-cluster-id",
                str(self.cluster_id),
            ]
        )
        if self.shard_id is not None:
            command.extend(["--hot-standby-shard-id", str(self.shard_id)])
        if self.table_id is not None:
            command.extend(["--hot-standby-table-id", str(self.table_id)])
        if (
            self.role == "primary"
            and self.sync_standby_name is not None
            and self.table_id is not None
        ):
            command.extend(
                [
                    "--hot-standby-sync-mode",
                    "remote_apply",
                    "--hot-standby-sync-selection",
                    "first",
                    "--hot-standby-sync-required",
                    "1",
                    "--hot-standby-sync-standby",
                    self.sync_standby_name,
                    "--hot-standby-sync-failure",
                    "block",
                ]
            )
        command.extend(
            [
                "--hot-standby-timeline-id",
                str(self.timeline_id),
                "--hot-standby-epoch",
                str(self.epoch),
            ]
        )
        self._launch(command)

    def _launch(self, command):
        command.extend(self.extra_runtime_args)
        env = os.environ.copy()
        if self.metadata_keyring is not None:
            env["ANTFLY_STANDALONE_METADATA_KEYRING"] = str(self.metadata_keyring)
        if self.admin_token_env is not None:
            command.extend(["--admin-token-env", self.admin_token_env])
            assert self.admin_token is not None
            env[self.admin_token_env] = self.admin_token

        self.proc = self.port_reservations.handoff_to(
            (self.port, self.health_port),
            lambda: subprocess.Popen(
                command,
                stdout=self.log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
                env=env,
            ),
        )
        if not wait_for_server(
            self.url, path="/readyz", timeout=30.0, processes=[("server", self.proc)]
        ):
            logs = self.debug_logs()
            self.stop()
            raise RuntimeError(
                f"HA {self.role} node failed to start at {self.url}\n{logs}"
            )

    def reset_ha_state(self) -> None:
        self.stop()
        if self.ha_root.exists():
            shutil.rmtree(self.ha_root)

    def _stop_process(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def stop(self) -> None:
        self._stop_process()
        self.port_reservations.ensure_reserved(self.port, self.health_port)

    def restart(self, *, enable_replication: bool = True) -> None:
        self.stop()
        self.log_file.close()
        self.log_file = self.log_path.open("a")
        self.start(enable_replication=enable_replication)

    def close(self) -> None:
        self._stop_process()
        self.port_reservations.close()
        self.log_file.close()

    def debug_logs(self) -> str:
        self.log_file.flush()
        return _read_log_tail(self.log_path)

    def admin_headers(self) -> dict[str, str] | None:
        if self.admin_token is None:
            return None
        return {"Authorization": f"Bearer {self.admin_token}"}

    def _request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        try:
            return requests.request(method, url, **kwargs)
        except requests.RequestException as err:
            exit_code = self.proc.poll() if self.proc is not None else None
            err.add_note(
                f"HA {self.role} request failed; process_exit_code={exit_code}\n"
                f"[logs]\n{self.debug_logs()}"
            )
            raise

    def admin_get_response(
        self, path: str, *, request_timeout_s: float = 10.0, **params: Any
    ) -> requests.Response:
        return self._request(
            "GET",
            f"{self.url}{HA_ADMIN_ROOT}{path}",
            params=params,
            headers=self.admin_headers(),
            timeout=request_timeout_s,
        )

    def admin_post_response(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        request_timeout_s: float = 10.0,
    ) -> requests.Response:
        return self._request(
            "POST",
            f"{self.url}{HA_ADMIN_ROOT}{path}",
            json=payload,
            headers=self.admin_headers(),
            timeout=request_timeout_s,
        )

    def admin_get(self, path: str, **params: Any) -> dict[str, Any]:
        deadline = time.monotonic() + HA_TRANSITION_RETRY_TIMEOUT_S
        while True:
            response = self.admin_get_response(path, **params)
            if not _is_ha_transition_busy(response):
                return self._check(response)
            if time.monotonic() >= deadline:
                return self._check(response)
            # HA GETs are observations. The runtime deliberately sheds them
            # while a role transition owns the state mutex, so retry the exact
            # transient response without weakening any other failure signal.
            time.sleep(HA_TRANSITION_RETRY_INTERVAL_S)

    def admin_post(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        timeout_s: float = HA_TRANSITION_RETRY_TIMEOUT_S,
        request_timeout_s: float = 10.0,
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        while True:
            response = self.admin_post_response(
                path,
                payload,
                request_timeout_s=max(
                    0.001, min(request_timeout_s, deadline - time.monotonic())
                ),
            )
            if not _is_ha_post_not_admitted(path, response):
                return self._check(response)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return self._check(response)
            time.sleep(min(HA_TRANSITION_RETRY_INTERVAL_S, remaining))
            if time.monotonic() >= deadline:
                return self._check(response)

    def create_table(
        self,
        table_name: str,
        *,
        schema: dict[str, Any] | None = None,
        storage: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        definition: dict[str, Any] = {"num_shards": 1}
        if schema is not None:
            definition["schema"] = schema
        if storage is not None:
            definition["storage"] = storage
        response = self._request(
            "POST",
            f"{self.url}{DB_API_ROOT}/tables/{table_name}",
            json=definition,
            timeout=30,
        )
        return self._check(response)

    def batch_write(
        self, table_name: str, inserts: dict[str, dict[str, Any]]
    ) -> dict[str, Any]:
        response = self.batch_write_response(table_name, inserts)
        return self._check(response)

    def batch_write_response(
        self, table_name: str, inserts: dict[str, dict[str, Any]]
    ) -> requests.Response:
        return self.submit_batch_response(table_name, {"inserts": inserts})

    def submit_batch_response(
        self, table_name: str, batch: dict[str, Any]
    ) -> requests.Response:
        return self._request(
            "POST",
            f"{self.url}{DB_API_ROOT}/tables/{table_name}/batch",
            json=batch,
            timeout=30,
        )

    def lookup_key(
        self, table_name: str, key: str, *, consistency: str | None = None
    ) -> dict[str, Any]:
        params = {"consistency": consistency} if consistency is not None else None
        response = self._request(
            "GET",
            f"{self.url}{DB_API_ROOT}{lookup_key_path(table_name, key)}",
            params=params,
            timeout=30,
        )
        return self._check(response)

    def _check(self, response: requests.Response) -> dict[str, Any]:
        if response.status_code >= 400:
            raise requests.HTTPError(
                f"{response.status_code} {response.reason} for {response.request.method} {response.url}\n"
                f"[body]\n{response.text}\n[logs]\n{self.debug_logs()}",
                response=response,
            )
        return response.json()


def _test_response(status_code: int, body: bytes) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response._content = body
    response.request = requests.Request(
        "POST", f"http://127.0.0.1{HA_ADMIN_ROOT}/test"
    ).prepare()
    response.url = response.request.url
    return response


def test_admin_post_retries_exact_pre_dispatch_transition_busy(
    monkeypatch: pytest.MonkeyPatch,
):
    node = object.__new__(HAStandaloneNode)
    responses = iter(
        [
            _test_response(503, HA_TRANSITION_BUSY_BODY),
            _test_response(200, b'{"result":"ok"}'),
        ]
    )
    attempts = 0

    def next_response(
        _path: str, _payload: dict[str, Any], **_kwargs: Any
    ) -> requests.Response:
        nonlocal attempts
        attempts += 1
        return next(responses)

    node.admin_post_response = next_response
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)

    assert node.admin_post("/test", {}) == {"result": "ok"}
    assert attempts == 2


def test_admin_post_does_not_retry_ambiguous_service_unavailable():
    node = object.__new__(HAStandaloneNode)
    attempts = 0

    def unavailable(
        _path: str, _payload: dict[str, Any], **_kwargs: Any
    ) -> requests.Response:
        nonlocal attempts
        attempts += 1
        return _test_response(503, b"upstream unavailable")

    node.admin_post_response = unavailable
    node.debug_logs = lambda: "test logs"

    with pytest.raises(requests.HTTPError, match="upstream unavailable"):
        node.admin_post("/test", {})
    assert attempts == 1


def test_admin_capture_retries_only_pre_admission_busy_with_same_identity(
    monkeypatch: pytest.MonkeyPatch,
):
    node = object.__new__(HAStandaloneNode)
    payload = {"slot_name": "standby-a", "generation": "same-generation"}
    requests_seen = []
    responses = iter(
        [
            _test_response(503, b"HASeedSnapshotRuntimeBusy"),
            _test_response(503, HA_TRANSITION_BUSY_BODY),
            _test_response(200, b'{"already_captured":false}'),
        ]
    )

    def next_response(path, body, *, request_timeout_s):
        assert 0 < request_timeout_s <= 10
        requests_seen.append((path, body))
        return next(responses)

    node.admin_post_response = next_response
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    assert node.admin_post("/base-backups/capture", payload) == {
        "already_captured": False
    }
    assert requests_seen == [("/base-backups/capture", payload)] * 3
    assert all(body is payload for _, body in requests_seen)


@pytest.mark.parametrize(
    ("path", "status", "body"),
    [
        ("/standby/bootstrap", 503, b"HASeedSnapshotRuntimeBusy"),
        ("/base-backups/capture", 500, b"HASeedSnapshotRuntimeBusy"),
        ("/base-backups/capture", 503, b"HASeedSnapshotRuntimeBusy\n"),
        ("/base-backups/capture", 503, b"capture outcome unknown"),
    ],
)
def test_admin_capture_never_replays_unclassified_errors(path, status, body):
    node = object.__new__(HAStandaloneNode)
    attempts = []

    def next_response(*args, **kwargs):
        attempts.append(args)
        return _test_response(status, body)

    node.admin_post_response = next_response
    node.debug_logs = lambda: "test logs"
    with pytest.raises(requests.HTTPError):
        node.admin_post(path, {})
    assert len(attempts) == 1


@pytest.mark.parametrize("error", [requests.Timeout, requests.ConnectionError])
def test_admin_capture_does_not_replay_unknown_transport_outcome(error):
    node = object.__new__(HAStandaloneNode)
    attempts = []

    def next_response(*args, **kwargs):
        attempts.append(args)
        raise error("reply lost")

    node.admin_post_response = next_response
    with pytest.raises(error, match="reply lost"):
        node.admin_post("/base-backups/capture", {})
    assert len(attempts) == 1


def test_admin_capture_admission_budget_includes_request_and_sleep(
    monkeypatch: pytest.MonkeyPatch,
):
    node = object.__new__(HAStandaloneNode)
    now = [0.0]
    timeouts = []
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))

    def busy(_path, _payload, *, request_timeout_s):
        timeouts.append(request_timeout_s)
        now[0] += request_timeout_s
        return _test_response(503, b"HASeedSnapshotRuntimeBusy")

    node.admin_post_response = busy
    node.debug_logs = lambda: "test logs"
    with pytest.raises(requests.HTTPError, match="HASeedSnapshotRuntimeBusy"):
        node.admin_post("/base-backups/capture", {})
    assert timeouts == pytest.approx([10.0, 9.9])
    assert now[0] == pytest.approx(HA_TRANSITION_RETRY_TIMEOUT_S)


def test_admin_capture_can_outlive_server_preflight_without_replay(
    monkeypatch: pytest.MonkeyPatch,
):
    node = object.__new__(HAStandaloneNode)
    now = [0.0]
    timeouts = []
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    def captured(_path, _payload, *, request_timeout_s):
        timeouts.append(request_timeout_s)
        now[0] += 31.0
        return _test_response(200, b"{}")

    node.admin_post_response = captured
    node._check = lambda response: response.json()
    assert (
        node.admin_post(
            "/base-backups/capture", {}, timeout_s=60.0, request_timeout_s=60.0
        )
        == {}
    )
    assert timeouts == [60.0]


class HACluster:
    def __init__(self, binary: str, *, workspace=None):
        with ExitStack() as setup:
            self.tempdir = tempfile.TemporaryDirectory(
                prefix="antfly-ha-standby-e2e-", dir=workspace
            )
            self.verifier_volume = None
            setup.callback(self.tempdir.cleanup)
            self.root = Path(self.tempdir.name).resolve()
            self.admin_token_env = "ANTFLY_HA_E2E_ADMIN_TOKEN"
            self.admin_token = "ha-e2e-secret-token"
            self.primary = HAStandaloneNode(
                binary=binary,
                root=self.root,
                role="primary",
                node_id="primary-a",
                cluster_id=HA_TEST_CLUSTER_ID,
                timeline_id=1,
                epoch=1,
                sync_standby_name="standby-a",
                admin_token_env=self.admin_token_env,
                admin_token=self.admin_token,
            )
            setup.callback(self.primary.close)
            self.standby = HAStandaloneNode(
                binary=binary,
                root=self.root,
                role="standby",
                node_id="standby-a",
                cluster_id=HA_TEST_CLUSTER_ID,
                timeline_id=1,
                epoch=1,
                upstream_url=self.primary.url,
                slot_name="standby-a",
                admin_token_env=self.admin_token_env,
                admin_token=self.admin_token,
            )
            setup.callback(self.standby.close)
            setup.pop_all()

    def remount_stopped_volume(self, volume_offline):
        """Release both writers and their diagnostics before remounting the HA roots."""
        nodes = self.primary, self.standby
        assert all(node.proc is None for node in nodes)
        for node in nodes:
            node.log_file.close()
        with volume_offline():
            assert not self.root.exists()
        assert self.root.parent.is_mount() and self.root.is_dir()
        for node in nodes:
            node.log_file = node.log_path.open("a")

    def configure_table_identity(self, *, shard_id: int, table_id: int) -> None:
        for node in (self.primary, self.standby):
            node.shard_id = shard_id
            node.table_id = table_id

    @staticmethod
    def cli_flags(values):
        return [
            part
            for key, value in values.items()
            for part in ("--" + key.replace("_", "-"), str(value))
        ]

    def seed_artifact(self, action, capture, generation, slot, binding, **values):
        arguments = {
            "generation": generation,
            "slot": slot,
            "capture_receipt_sha256": capture["capture_receipt_sha256"],
            **binding,
            **values,
        }
        result = subprocess.run(
            [
                self.primary.binary,
                "standby",
                "artifact",
                action,
                *self.cli_flags(arguments),
            ],
            capture_output=True,
            text=True,
            timeout=90,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return json.loads(result.stdout)

    def seed_identity(self):
        return {
            "cluster_id": self.primary.cluster_id,
            "shard_id": self.primary.shard_id or 0,
            "table_id": self.primary.table_id or 0,
            "timeline_id": self.primary.timeline_id,
            "epoch": self.primary.epoch,
        }

    def activate_captured_seed(self, capture, generation, slot, binding, target):
        return self.seed_artifact(
            "activate",
            capture,
            generation,
            slot,
            binding,
            staging_root=self.root / "standby-staging",
            target_root=target,
            target_local_node_id=1,
            target_replica_id=1,
            **self.seed_identity(),
        )

    def materialize_captured_seed(self, capture, generation, slot, binding):
        location = (self.root / "object-store").as_uri()
        self.seed_artifact(
            "publish",
            capture,
            generation,
            slot,
            binding,
            location=location,
            manifest=capture["manifest_path"],
            content_root=capture["content_root"],
            capture_receipt=Path(capture["generation_root"]) / "COMPLETE.json",
        )
        self.seed_artifact(
            "restore",
            capture,
            generation,
            slot,
            binding,
            location=location,
            staging_root=self.root / "standby-staging",
            **self.seed_identity(),
        )
        target = self.standby.node_root / "standby-generations"
        return self.activate_captured_seed(
            capture, generation, slot, binding, target
        ), target

    def seed_standby_catalog_from_primary(self) -> dict[str, Any]:
        backup_root = self.root / "base-backup"
        if backup_root.exists():
            shutil.rmtree(backup_root)
        capture, generation, binding = self.primary.capture_seed()
        activated, target = self.materialize_captured_seed(
            capture, generation, "catalog-inspection", binding
        )
        metadata = target / activated["generation_path"] / "metadata"
        shutil.copytree(metadata, backup_root / "metadata")
        shutil.copytree(metadata, self.standby.node_root / "metadata")
        files = [
            {
                "path": path.relative_to(backup_root).as_posix(),
                "kind": HA_BACKUP_FILE_KIND_METADATA,
                "data": path.read_bytes(),
            }
            for path in sorted((backup_root / "metadata").rglob("*"))
            if path.is_file()
        ]

        manifest_id = "base-standby-a"
        begun = self.primary.admin_post(
            "/base-backups",
            {"slot_name": "standby-a", "manifest_id": manifest_id},
        )
        assert begun["slot_name"] == "standby-a"
        assert begun["manifest_id"] == manifest_id
        _assert_action_receipt(
            begun,
            action_id=f"base_backup_begin:{manifest_id}",
            action_kind="base_backup_begin",
            target=manifest_id,
            state="applied",
            node_id=self.primary.node_id,
        )
        backup_lsn = int(begun["backup_lsn"])
        manifest_path = backup_root / "backup.afha"
        manifest_path.write_bytes(
            _encode_ha_backup_manifest(
                identity=_identity(self),
                manifest_id=manifest_id,
                backup_lsn=backup_lsn,
                checkpoint_lsn=backup_lsn,
                files=files,
            )
        )
        finished = self.primary.admin_post(
            "/base-backups/finish",
            {"manifest_path": str(manifest_path)},
        )
        assert finished["manifest_id"] == manifest_id
        assert int(finished["backup_lsn"]) == backup_lsn
        assert int(finished["end_record_lsn"]) >= backup_lsn
        _assert_action_receipt(
            finished,
            action_id=f"base_backup_finish:{manifest_id}",
            action_kind="base_backup_finish",
            target=manifest_id,
            state="applied",
            node_id=self.primary.node_id,
        )
        return {
            "backup_lsn": backup_lsn,
            "content_root": backup_root,
            "finished": finished,
            "manifest_id": manifest_id,
            "manifest_path": manifest_path,
        }

    def activate_seeded_slot(
        self,
        seed: dict[str, Any],
        bootstrapped: dict[str, Any],
    ) -> dict[str, Any]:
        generation = f"seed-{self.standby.node_id}-{seed['backup_lsn']}"
        seed_receipt_sha256 = _canonical_json_sha256(bootstrapped)
        capture_receipt_sha256 = _canonical_json_sha256(seed["finished"])
        manifest_sha256 = hashlib.sha256(seed["manifest_path"].read_bytes()).hexdigest()
        aggregate_sha256 = hashlib.sha256(
            b"antfly-ha-seed-activation-v1\0"
            + bytes.fromhex(seed_receipt_sha256)
            + bytes.fromhex(capture_receipt_sha256)
            + bytes.fromhex(manifest_sha256)
        ).hexdigest()
        return self.primary.admin_post(
            "/base-backups/activate",
            {
                "slot_name": self.standby.node_id,
                "generation": generation,
                "manifest_id": seed["manifest_id"],
                "timeline_id": self.primary.timeline_id,
                "checkpoint_lsn": seed["backup_lsn"],
                "seed_receipt_sha256": seed_receipt_sha256,
                "capture_receipt_sha256": capture_receipt_sha256,
                "manifest_sha256": manifest_sha256,
                "aggregate_sha256": aggregate_sha256,
            },
        )

    def close(self, *, test_failed: bool = False) -> None:
        self.standby.close()
        self.primary.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()

    def debug_logs(self) -> str:
        return f"[primary]\n{self.primary.debug_logs()}\n[standby]\n{self.standby.debug_logs()}"


@contextmanager
def _standby_storage(request):
    if os.environ.get(
        "ANTFLY_QUALIFY_ENCRYPTED_VOLUMES"
    ) != "1" or request.node.originalname not in (
        "test_standby_promotion_preserves_context_vectors",
        "test_released_plaintext_standby_verifier_upgrade",
        "test_standby_promotion_preserves_artifact_source_access",
        "test_standby_promotion_preserves_ranked_graph_grants",
        "test_standby_promotion_preserves_statement_grants",
        "test_standby_promotion_preserves_cypher_statement_grants",
        "test_standby_metadata_seed_activation_and_retirement",
    ):
        yield None, None
        return
    from encrypted_volumes import encrypted_disk, encrypted_image

    with (
        encrypted_image("standby-seed") as workspace,
        encrypted_disk("standby-verifiers") as (archive, offline),
    ):
        assert workspace.stat().st_dev != archive.stat().st_dev
        yield workspace, (archive, offline, request)


@pytest.fixture
def ha_cluster(request: pytest.FixtureRequest) -> HACluster:
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"Antfly binary not found: {binary}")
    if Path(binary).name != "antfly":
        pytest.skip("HA standby e2e requires the supported Zig antfly binary")
    if not _binary_supports_ha_standalone(binary):
        pytest.skip(
            f"Antfly binary does not expose HA standalone flags; rebuild current Zig binary: {binary}"
        )

    # Other suites import this fixture directly. Keep storage lifetime with
    # the cluster so those suites need no additional fixture registration.
    with _standby_storage(request) as (workspace, volume):
        cluster = HACluster(binary, workspace=workspace)
        try:
            if workspace:
                assert cluster.root.stat().st_dev == workspace.stat().st_dev
                cluster.verifier_volume = volume
            yield cluster
        finally:
            report = getattr(request.node, "rep_call", None)
            test_failed = bool(report and report.failed)
            if test_failed:
                print(cluster.debug_logs())
            cluster.close(test_failed=test_failed)


def _wait_for_standby_applied(
    cluster: HACluster,
    lsn: int,
    *,
    timeout_s: float = 20.0,
    require_live_replication: bool = False,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_snapshot: dict[str, Any] | None = None
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        proc = cluster.standby.proc
        if proc is None or proc.poll() is not None:
            raise AssertionError(
                f"standby exited while waiting for LSN {lsn}\n{cluster.debug_logs()}"
            )
        try:
            response = cluster.standby.admin_get_response(
                "/status",
                upstream_lsn=lsn,
                request_timeout_s=max(0.001, min(10.0, deadline - time.monotonic())),
            )
            status = cluster.standby._check(response)
        except requests.RequestException as err:
            last_error = err
            time.sleep(0.25)
            continue
        snapshot = status["snapshot"]
        last_snapshot = snapshot
        # Bootstrap/restart restores durable LSNs before the background pull
        # loop has contacted the primary. A successful round includes the
        # upstream status acknowledgement; /readyz and restored progress alone
        # cannot establish that synchronous replication is running.
        replication_ready = not require_live_replication or (
            (snapshot.get("last_success_ns") or 0) > 0
            and snapshot.get("last_error") is None
        )
        if (
            snapshot["received_lsn"] >= lsn
            and snapshot["applied_lsn"] >= lsn
            and replication_ready
        ):
            return snapshot
        time.sleep(0.25)
    raise AssertionError(
        f"standby did not apply through LSN {lsn}; require_live_replication={require_live_replication}; "
        f"last={last_snapshot}; last_error={last_error}\n"
        f"{cluster.debug_logs()}"
    )


def _wait_for_promoted_write_check(
    cluster: HACluster,
    payload: dict[str, Any],
    *,
    timeout_s: float = 20.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    last_response: str | None = None
    while time.monotonic() < deadline:
        if cluster.standby.proc is not None and cluster.standby.proc.poll() is not None:
            break
        try:
            response = cluster.standby.admin_post_response("/write/check", payload)
        except requests.RequestException as err:
            last_error = err
            time.sleep(0.1)
            continue
        if response.ok:
            return cluster.standby._check(response)
        last_response = f"{response.status_code}: {response.text}"
        if response.status_code not in {409, 503}:
            return cluster.standby._check(response)
        time.sleep(0.1)
    exit_code = (
        cluster.standby.proc.poll() if cluster.standby.proc is not None else None
    )
    raise AssertionError(
        "promoted standby did not expose its write decision before the deadline; "
        f"exit_code={exit_code}; last_response={last_response}; last_error={last_error}\n"
        f"{cluster.debug_logs()}"
    )


def _wait_for_promoted_primary_missing_lookup(
    cluster: HACluster,
    table_name: str,
    key: str,
    *,
    timeout_s: float = 20.0,
) -> requests.Response:
    """Wait for the asynchronous promotion handoff to reach the public gate."""
    deadline = time.monotonic() + timeout_s
    last_response: str | None = None
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if cluster.standby.proc is not None and cluster.standby.proc.poll() is not None:
            break
        try:
            response = requests.get(
                f"{cluster.standby.url}{DB_API_ROOT}{lookup_key_path(table_name, key)}",
                timeout=30,
            )
        except requests.RequestException as err:
            last_error = err
            time.sleep(0.1)
            continue
        if response.status_code == 404:
            return response
        last_response = f"{response.status_code}: {response.text}"
        if response.status_code != 503 or response.text != "read requires primary":
            cluster.standby._check(response)
            raise AssertionError(f"promoted primary unexpectedly contained {key!r}")
        time.sleep(0.1)
    exit_code = (
        cluster.standby.proc.poll() if cluster.standby.proc is not None else None
    )
    raise AssertionError(
        "promoted standby did not publish primary read authority before the deadline; "
        f"exit_code={exit_code}; last_response={last_response}; last_error={last_error}\n"
        f"{cluster.debug_logs()}"
    )


def _wait_for_standby_lookup(
    cluster: HACluster,
    table_name: str,
    key: str,
    *,
    timeout_s: float = 20.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return cluster.standby.lookup_key(table_name, key, consistency="stale")
        except requests.HTTPError as err:
            if err.response is not None and err.response.status_code == 404:
                last_error = err
                time.sleep(0.25)
                continue
            raise
        except requests.RequestException as err:
            last_error = err
            time.sleep(0.25)
    raise AssertionError(
        f"standby lookup for {key!r} did not become visible; last_error={last_error}\n{cluster.debug_logs()}"
    )


def _primary_lsn(cluster: HACluster, *, timeout_s: float = 20.0) -> int:
    deadline = time.monotonic() + timeout_s
    last_response: requests.Response | None = None
    while time.monotonic() < deadline:
        response = cluster.primary.admin_get_response("/primary/status")
        last_response = response
        if response.status_code == 200:
            status = cluster.primary._check(response)
            return int(status["snapshot"]["current_lsn"])
        if response.status_code == 503 and response.text == "HAStateTransitionBusy":
            time.sleep(0.1)
            continue
        cluster.primary._check(response)
    raise AssertionError(
        "primary status remained transition-busy before the deadline; "
        f"last_response={last_response}\n{cluster.debug_logs()}"
    )


def _wait_for_primary_slot_applied(
    cluster: HACluster,
    slot_name: str,
    lsn: int,
    *,
    timeout_s: float = 20.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_slot: dict[str, Any] | None = None
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            status = cluster.primary.admin_get("/primary/status")
            slot = _slot_by_name(status, slot_name)
        except (StopIteration, requests.RequestException) as err:
            last_error = err
            time.sleep(0.25)
            continue
        last_slot = slot
        if slot["received_lsn"] >= lsn and slot["applied_lsn"] >= lsn:
            return slot
        time.sleep(0.25)
    raise AssertionError(
        f"primary slot {slot_name!r} did not observe standby progress through LSN {lsn}; "
        f"last={last_slot}; last_error={last_error}\n{cluster.debug_logs()}"
    )


def _write_and_wait_for_standby_durability(cluster, table_name, inserts):
    """Send once, then require both replay and the primary's durable ACK."""
    response = cluster.primary.batch_write_response(table_name, inserts)
    return _wait_for_batch_durability(cluster, response)


def _wait_for_batch_durability(cluster, response):
    pending = response.status_code == 503 and response.text == (
        "write committed locally; standby durability acknowledgment pending"
    )
    if not pending:
        cluster.primary._check(response)
    # A prior successful replication round cannot guarantee that the next
    # write's ACK arrives inside its two-second response budget. Replaying
    # this post-commit outcome would issue another mutation. Reconcile the
    # original write through actual progress; all document assertions follow.
    deadline = time.monotonic() + 20.0
    lsn = _primary_lsn(cluster)
    snapshot = _wait_for_standby_applied(
        cluster, lsn, timeout_s=max(0.0, deadline - time.monotonic())
    )
    _wait_for_primary_slot_applied(
        cluster,
        "standby-a",
        lsn,
        timeout_s=max(0.0, deadline - time.monotonic()),
    )
    return lsn, snapshot


def _table_identity_from_catalog(
    node: HAStandaloneNode, table_name: str
) -> tuple[int, int]:
    catalog = node.capture_catalog()
    resource = next(
        resource
        for resource in catalog["system_catalog"]["resources"]
        if resource["kind"] == "table" and resource["name"] == table_name
    )
    table_name = resource["storage_name"]
    table = next(table for table in catalog["tables"] if table["name"] == table_name)
    table_id = int(table["table_id"])
    table_range = next(
        record for record in catalog["ranges"] if int(record["table_id"]) == table_id
    )
    return int(table_range["group_id"]), table_id


def _identity(cluster: HACluster) -> dict[str, int]:
    assert cluster.primary.shard_id is not None
    assert cluster.primary.table_id is not None
    return {
        "cluster_id": cluster.primary.cluster_id,
        "shard_id": cluster.primary.shard_id,
        "table_id": cluster.primary.table_id,
        "timeline_id": cluster.primary.timeline_id,
        "epoch": cluster.primary.epoch,
    }


def _canonical_json_sha256(value: dict[str, Any]) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _encode_ha_backup_manifest(
    *,
    identity: dict[str, int],
    manifest_id: str,
    backup_lsn: int,
    checkpoint_lsn: int,
    files: list[dict[str, Any]],
) -> bytes:
    manifest_id_bytes = manifest_id.encode()
    body = bytearray(manifest_id_bytes)
    for file in files:
        path_bytes = str(file["path"]).encode()
        data = bytes(file["data"])
        body.extend(
            struct.pack(
                "<HHIQIII",
                int(file["kind"]),
                0,
                0,
                len(data),
                zlib.crc32(data) & 0xFFFFFFFF,
                len(path_bytes),
                0,
            )
        )
        assert HA_BACKUP_ENTRY_HEADER_SIZE == struct.calcsize("<HHIQIII")
        body.extend(path_bytes)

    header = bytearray(HA_BACKUP_HEADER_SIZE)
    header[0:8] = HA_BACKUP_MAGIC
    struct.pack_into("<H", header, 8, HA_BACKUP_FORMAT_VERSION)
    struct.pack_into("<H", header, 10, HA_BACKUP_HEADER_SIZE)
    struct.pack_into("<I", header, 12, 0)
    struct.pack_into("<Q", header, 16, identity["cluster_id"])
    struct.pack_into("<Q", header, 24, identity["shard_id"])
    struct.pack_into("<Q", header, 32, identity["table_id"])
    struct.pack_into("<Q", header, 40, identity["timeline_id"])
    struct.pack_into("<Q", header, 48, identity["epoch"])
    struct.pack_into("<Q", header, 56, backup_lsn)
    struct.pack_into("<Q", header, 64, checkpoint_lsn)
    struct.pack_into("<I", header, 72, len(files))
    struct.pack_into("<I", header, 76, len(manifest_id_bytes))
    struct.pack_into("<Q", header, 80, len(body))
    struct.pack_into("<I", header, 88, zlib.crc32(body) & 0xFFFFFFFF)
    struct.pack_into("<I", header, 92, zlib.crc32(header[:92]) & 0xFFFFFFFF)
    return bytes(header + body)


def _promotion_fence_request(cluster: HACluster, required_lsn: int) -> dict[str, Any]:
    return {
        # Model the exact Kubernetes Lease transition generation supplied by
        # the operator. Runtime receipts must preserve this external value.
        "generation": 1,
        "identity": _identity(cluster),
        "old_primary_id": cluster.primary.node_id,
        "promoted_node_id": cluster.standby.node_id,
        "new_timeline_id": cluster.primary.timeline_id + 1,
        "new_epoch": cluster.primary.epoch + 1,
        "required_lsn": required_lsn,
        "observed_lsn": required_lsn,
        "force": False,
        "reason": "ha-standby-e2e",
    }


def _whole_instance_identity(cluster: HACluster) -> dict[str, int]:
    return {
        "cluster_id": cluster.standby.cluster_id,
        "shard_id": 0,
        "table_id": 0,
        "timeline_id": cluster.standby.timeline_id,
        "epoch": cluster.standby.epoch,
    }


def _assert_action_receipt(
    response: dict[str, Any],
    *,
    action_id: str,
    action_kind: str,
    target: str,
    state: str,
    node_id: str,
) -> dict[str, Any]:
    action = response["action"]
    assert action["action_id"] == action_id
    assert action["action_kind"] == action_kind
    assert action["target"] == target
    assert action["state"] == state
    assert action["node_id"] == node_id
    return action


def _binary_supports_ha_standalone(binary: str) -> bool:
    result = subprocess.run(
        [binary, "standalone", "--help"],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=10,
        check=False,
    )
    return (
        "--hot-standby-primary-log" in result.stdout
        and "--hot-standby-log" in result.stdout
    )


def _assert_admin_requires_bearer(node: HAStandaloneNode, path: str) -> None:
    url = f"{node.url}{HA_ADMIN_ROOT}{path}"
    missing = requests.get(url, timeout=10)
    assert missing.status_code == 401, url
    wrong = requests.get(
        url,
        headers={"Authorization": "Bearer wrong-token"},
        timeout=10,
    )
    assert wrong.status_code == 401, url


def _assert_removed_admin_route(node: HAStandaloneNode, path: str) -> None:
    legacy = requests.get(
        f"{node.url}{HA_LEGACY_ADMIN_ROOT}{path}",
        headers=node.admin_headers(),
        timeout=10,
    )
    assert legacy.status_code == 404, legacy.text


def _assert_internal_replication_requires_bearer(node: HAStandaloneNode) -> None:
    url = f"{node.url}/internal/v1/standby/replication/identify"
    missing = requests.get(url, timeout=10)
    assert missing.status_code == 401
    wrong = requests.get(
        url,
        headers={"Authorization": "Bearer wrong-token"},
        timeout=10,
    )
    assert wrong.status_code == 401
    authorized = requests.get(url, headers=node.admin_headers(), timeout=10)
    assert authorized.status_code == 200
    assert authorized.json()["identity"]["cluster_id"] == node.cluster_id


def _sync_policy(
    mode: str, *, failure_policy: str = "block", standby_name: str = "standby-a"
) -> dict[str, Any]:
    return {
        "mode": mode,
        "selection": "first",
        "required": 1,
        "standby_names": [standby_name],
        "failure_policy": failure_policy,
    }


def _slot_by_name(status: dict[str, Any], slot_name: str) -> dict[str, Any]:
    return next(
        slot
        for slot in status["snapshot"]["slots"]
        if slot.get("slot_name", slot.get("name")) == slot_name
    )


def test_primary_migrates_legacy_ha_layout_to_canonical_standby_on_restart():
    """The server moves an existing pre-0.3 `ha/` tree to `standby/` itself,
    once, at startup (zig/HOT_STANDBY.md "Layout migration"). A node created
    under the legacy layout must come back up unchanged, under the canonical
    layout, when next started with canonical flags -- as the Kubernetes
    operator will do once it adopts the 0.3 path spellings.
    """
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"Antfly binary not found: {binary}")
    if Path(binary).name != "antfly":
        pytest.skip("HA standby e2e requires the supported Zig antfly binary")
    if not _binary_supports_ha_standalone(binary):
        pytest.skip(
            f"Antfly binary does not expose HA standalone flags; rebuild current Zig binary: {binary}"
        )

    with tempfile.TemporaryDirectory(
        prefix="antfly-ha-layout-migration-e2e-"
    ) as tempdir:
        root = Path(tempdir).resolve()
        table_name = "ha_layout_migration_docs"

        legacy_node = HAStandaloneNode(
            binary=binary,
            root=root,
            role="primary",
            node_id="primary-a",
            cluster_id=100,
            timeline_id=1,
            epoch=1,
            layout="ha",
            admin_token_env="ANTFLY_HA_E2E_ADMIN_TOKEN",
            admin_token="layout-migration-token",
        )
        try:
            legacy_node.start()
            legacy_node.create_table(table_name)
            before = legacy_node.admin_get("/primary/status")
            before_identity = before["snapshot"]["identity"]
            before_lsn = int(before["snapshot"]["current_lsn"])
            legacy_ha_root = legacy_node.ha_root
            assert legacy_ha_root.is_dir()
            assert (legacy_ha_root / "primary.wal").exists()
            assert (legacy_ha_root / "slots").exists()
        finally:
            legacy_node.close()

        canonical_node = HAStandaloneNode(
            binary=binary,
            root=root,
            role="primary",
            node_id="primary-a",
            cluster_id=100,
            timeline_id=1,
            epoch=1,
            layout="standby",
            admin_token_env="ANTFLY_HA_E2E_ADMIN_TOKEN",
            admin_token="layout-migration-token",
        )
        try:
            canonical_node.start()
            assert not legacy_ha_root.exists()
            assert (canonical_node.ha_root / "primary.wal").exists()
            assert (canonical_node.ha_root / "slots").exists()

            after = canonical_node.admin_get("/primary/status")
            assert after["snapshot"]["identity"] == before_identity
            assert int(after["snapshot"]["current_lsn"]) == before_lsn
        finally:
            canonical_node.close()


@pytest.mark.parametrize(
    "pq_authentication", (False, True), ids=("hybrid", "hybrid-mldsa87")
)
def test_standby_requires_hybrid_tls_with_private_ca(
    ha_cluster: HACluster,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    pq_authentication: bool,
    record_property,
):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    if not haproxy or not openssl:
        pytest.skip("Requires HAProxy and OpenSSL with ML-KEM-1024")
    group = "SecP384r1MLKEM1024"
    groups = subprocess.run(
        [openssl, "list", "-tls1_3", "-tls-groups"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    required_groups = {group, "X25519MLKEM768"}
    if groups.returncode or not required_groups.issubset(
        groups.stdout.strip().split(":")
    ):
        pytest.skip("Standby TLS qualification requires ML-KEM-1024 and ML-KEM-768")

    if not pq_authentication:
        cert = tmp_path / "ca.pem"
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
        trusted_ca = cert
        trusted_pem = pem
    else:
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

        def issue_identity(name: str) -> tuple[Path, Path, Path]:
            issuer = tmp_path / f"{name}-ca.pem"
            ca_key = tmp_path / f"{name}-ca-key.pem"

            def run(command: list[str]) -> None:
                subprocess.run(
                    [openssl, *command], check=True, capture_output=True, timeout=15
                )

            run(
                [
                    "req",
                    "-x509",
                    "-newkey",
                    "ML-DSA-87",
                    "-nodes",
                    "-subj",
                    f"/CN=Antfly standby test CA {name}",
                    "-days",
                    "1",
                    "-addext",
                    "basicConstraints=critical,CA:TRUE",
                    "-keyout",
                    str(ca_key),
                    "-out",
                    str(issuer),
                ]
            )

            # Both leaves chain to the same trusted issuer. A rejected RSA
            # leaf must not be explainable by a missing root in the bundle.
            def leaf(algorithm: str, serial: int) -> Path:
                stem = f"{name}-{serial}"
                leaf_request = tmp_path / f"{stem}-leaf-request.pem"
                leaf_cert = tmp_path / f"{stem}-leaf.pem"
                leaf_key = tmp_path / f"{stem}-leaf-key.pem"
                commands = (
                    [
                        "req",
                        "-new",
                        "-newkey",
                        algorithm,
                        "-nodes",
                        "-subj",
                        "/CN=localhost",
                        "-addext",
                        "subjectAltName=DNS:localhost",
                        "-keyout",
                        str(leaf_key),
                        "-out",
                        str(leaf_request),
                    ],
                    [
                        "x509",
                        "-req",
                        "-in",
                        str(leaf_request),
                        "-CA",
                        str(issuer),
                        "-CAkey",
                        str(ca_key),
                        "-set_serial",
                        str(serial),
                        "-days",
                        "1",
                        "-copy_extensions",
                        "copy",
                        "-out",
                        str(leaf_cert),
                    ],
                )
                for command in commands:
                    run(command)
                identity = tmp_path / f"{stem}-proxy.pem"
                identity.write_bytes(leaf_cert.read_bytes() + leaf_key.read_bytes())
                return identity

            return issuer, leaf("ML-DSA-87", 2), leaf("rsa:2048", 3)

        trusted_ca, trusted_pem, trusted_rsa = issue_identity("original")
        replacement_ca, replacement_pem, replacement_rsa = issue_identity("replacement")
        overlapping_ca = tmp_path / "overlapping-ca.pem"
        overlapping_ca.write_bytes(
            trusted_ca.read_bytes() + replacement_ca.read_bytes()
        )

    proxy_config = tmp_path / "haproxy.cfg"

    table_name = "standby_pq_transport"
    ha_cluster.primary.start()
    ha_cluster.primary.create_table(table_name)
    shard_id, table_id = _table_identity_from_catalog(ha_cluster.primary, table_name)
    ha_cluster.primary.reset_ha_state()
    ha_cluster.configure_table_identity(shard_id=shard_id, table_id=table_id)
    ha_cluster.primary.start()

    seed = ha_cluster.seed_standby_catalog_from_primary()
    ha_cluster.standby.start(enable_replication=False)
    bootstrapped = ha_cluster.standby.admin_post(
        "/bootstrap",
        {
            "manifest_path": str(seed["manifest_path"]),
            "content_root": str(seed["content_root"]),
        },
    )
    ha_cluster.activate_seeded_slot(seed, bootstrapped)
    monkeypatch.setenv(
        "ANTFLY_STANDBY_TLS_KEY_EXCHANGE",
        "require_mlkem1024_mldsa87" if pq_authentication else "require_mlkem1024",
    )

    cases = [
        ("classical_group", "X25519", trusted_ca, trusted_pem, trusted_ca, "TlsAlert"),
        (
            "weaker_hybrid",
            "X25519MLKEM768",
            trusted_ca,
            trusted_pem,
            trusted_ca,
            "TlsAlert",
        ),
        (
            "untrusted_ca",
            group,
            trusted_ca,
            trusted_pem,
            None,
            "TlsCertificateNotVerified",
        ),
    ]
    if pq_authentication:
        cases.append(
            (
                "classical_identity",
                group,
                trusted_ca,
                trusted_rsa,
                trusted_ca,
                "TlsAlert",
            )
        )
    cases.append(("trusted", group, trusted_ca, trusted_pem, trusted_ca, None))
    if pq_authentication:
        cases.extend(
            [
                (
                    "overlap_original",
                    group,
                    trusted_ca,
                    trusted_pem,
                    overlapping_ca,
                    None,
                ),
                (
                    "rollover",
                    group,
                    replacement_ca,
                    replacement_pem,
                    overlapping_ca,
                    None,
                ),
                (
                    "retired_issuer",
                    group,
                    trusted_ca,
                    trusted_pem,
                    replacement_ca,
                    "TlsCertificateNotVerified",
                ),
                # Recheck the policy with the new trust bundle. Each control
                # has a working proxy and a single incompatible property.
                (
                    "replacement_classical_identity",
                    group,
                    replacement_ca,
                    replacement_rsa,
                    replacement_ca,
                    "TlsAlert",
                ),
                (
                    "replacement_classical_group",
                    "X25519",
                    replacement_ca,
                    replacement_pem,
                    replacement_ca,
                    "TlsAlert",
                ),
                (
                    "replacement_weaker_hybrid",
                    "X25519MLKEM768",
                    replacement_ca,
                    replacement_pem,
                    replacement_ca,
                    "TlsAlert",
                ),
                (
                    "replacement",
                    group,
                    replacement_ca,
                    replacement_pem,
                    replacement_ca,
                    None,
                ),
            ]
        )

    written = {}
    promoted = None
    for case, proxy_group, control_ca, proxy_pem, standby_ca, expected_failure in cases:
        if standby_ca is None:
            monkeypatch.delenv("ANTFLY_STANDBY_TLS_CA_FILE", raising=False)
        else:
            monkeypatch.setenv("ANTFLY_STANDBY_TLS_CA_FILE", str(standby_ca))
        with LoopbackPortReservations("127.0.0.1") as ports:
            port = ports.reserve()
            proxy_config.write_text(
                "defaults\n"
                "    mode tcp\n"
                "    timeout connect 5s\n"
                "    timeout client 30s\n"
                "    timeout server 30s\n"
                "listen wal\n"
                f"    bind 127.0.0.1:{port} ssl ssl-min-ver TLSv1.3 "
                f"crt {proxy_pem} curves {proxy_group} alpn http/1.1\n"
                f"    server primary 127.0.0.1:{ha_cluster.primary.port}\n",
                encoding="utf-8",
            )
            with (tmp_path / f"{case}.log").open("w") as logs:
                proxy = ports.handoff_to(
                    (port,),
                    lambda: subprocess.Popen(
                        [haproxy, "-db", "-f", str(proxy_config)],
                        stdout=logs,
                        stderr=subprocess.STDOUT,
                    ),
                )
                try:
                    assert wait_for_listener(f"tcp://127.0.0.1:{port}"), (
                        tmp_path / f"{case}.log"
                    ).read_text()
                    control = subprocess.run(
                        [
                            openssl,
                            "s_client",
                            "-quiet",
                            "-tls1_3",
                            "-connect",
                            f"127.0.0.1:{port}",
                            "-groups",
                            proxy_group,
                            "-verify_return_error",
                            "-verify_hostname",
                            "localhost",
                            "-CAfile",
                            str(control_ca),
                        ],
                        input="GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    assert control.stdout.startswith("HTTP/1.1 200 "), control.stderr
                    ha_cluster.standby.upstream_url = f"https://localhost:{port}"
                    if expected_failure is not None:
                        with pytest.raises(
                            RuntimeError, match=f"error\\.{expected_failure}"
                        ):
                            ha_cluster.standby.restart()
                        record_property(
                            "standby_tls_step", f"{case}:{expected_failure}"
                        )
                        continue

                    ha_cluster.standby.restart()
                    _wait_for_standby_applied(
                        ha_cluster, seed["backup_lsn"], require_live_replication=True
                    )
                    key = f"doc:{case}"
                    acknowledged_lsn, _ = _write_and_wait_for_standby_durability(
                        ha_cluster, table_name, {key: {"title": case}}
                    )
                    written[key] = case
                    for key, title in written.items():
                        assert (
                            _wait_for_standby_lookup(ha_cluster, table_name, key)[
                                "title"
                            ]
                            == title
                        )
                    record_property("standby_tls_step", f"{case}:{acknowledged_lsn}")
                    if case == "replacement":
                        # Keep the verified upstream available until the
                        # promotion decision is backed by the durable cut.
                        required_lsn = _primary_lsn(ha_cluster)
                        assert required_lsn == acknowledged_lsn
                        fence = _promotion_fence_request(ha_cluster, required_lsn)
                        ha_cluster.primary.admin_post("/fence", fence)
                        ha_cluster.standby.admin_post("/fence", fence)
                        promoted = ha_cluster.standby.admin_post(
                            "/promotion/current-fence", {}
                        )["promotion"]
                        assert promoted["data_loss_possible"] is False
                        assert promoted["switch_lsn"] == required_lsn + 1
                        old_primary_write = ha_cluster.primary.batch_write_response(
                            table_name, {"doc:fenced": {"title": "must not commit"}}
                        )
                        assert old_primary_write.status_code == 409, (
                            old_primary_write.text
                        )
                        assert old_primary_write.text == "fenced primary rejects writes"
                        record_property("standby_tls_step", "old_primary:fenced")
                        record_property(
                            "standby_tls_step", f"promotion:{promoted['switch_lsn']}"
                        )
                        ha_cluster.standby.stop()
                finally:
                    proxy.terminate()
                    try:
                        proxy.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proxy.kill()
                        proxy.wait()

    if not pq_authentication:
        return

    assert promoted is not None
    ha_cluster.primary.stop()
    # Use the normal standby startup configuration. The persisted promotion
    # must take effect before the first fetch to the now-offline upstream.
    ha_cluster.standby.start()

    write_check = _wait_for_promoted_write_check(
        ha_cluster,
        {
            "role": "standby",
            "expected_identity": promoted["new_identity"],
        },
    )
    assert write_check["decision"]["action"] == "open_promoted_primary"
    assert write_check["decision"]["durable_lsn"] == promoted["switch_lsn"]
    _wait_for_promoted_primary_missing_lookup(ha_cluster, table_name, "doc:fenced")
    for key, title in written.items():
        assert ha_cluster.standby.lookup_key(table_name, key)["title"] == title
    record_property(
        "standby_tls_step", f"reopened:{write_check['decision']['durable_lsn']}"
    )


def _bootstrap_table_standby(
    ha_cluster: HACluster, table_name: str, *, recovery_workload: bool = False
) -> int:
    ha_cluster.primary.start()
    created = ha_cluster.primary.create_table(
        table_name, schema=RECOVERY_SCHEMA if recovery_workload else None
    )
    assert created["name"] == table_name
    if recovery_workload:
        # Seed the catalog with the explicit index before enabling HA.
        with requests.Session() as session:
            create_recovery_index(
                session, f"{ha_cluster.primary.url}{DB_API_ROOT}", table_name
            )
    shard_id, table_id = _table_identity_from_catalog(ha_cluster.primary, table_name)
    ha_cluster.primary.reset_ha_state()
    ha_cluster.configure_table_identity(shard_id=shard_id, table_id=table_id)
    ha_cluster.primary.start()
    _assert_admin_requires_bearer(ha_cluster.primary, "/primary/status")
    _assert_removed_admin_route(ha_cluster.primary, "/primary/status")
    _assert_internal_replication_requires_bearer(ha_cluster.primary)

    seed = ha_cluster.seed_standby_catalog_from_primary()
    assert seed["backup_lsn"] >= 1

    ha_cluster.standby.start(enable_replication=False)
    _assert_admin_requires_bearer(ha_cluster.standby, "/status")
    bootstrapped = ha_cluster.standby.admin_post(
        "/bootstrap",
        {
            "manifest_path": str(seed["manifest_path"]),
            "content_root": str(seed["content_root"]),
        },
    )
    assert bootstrapped["manifest_id"] == seed["manifest_id"]
    assert int(bootstrapped["backup_lsn"]) == seed["backup_lsn"]
    assert int(bootstrapped["checkpoint_lsn"]) == seed["backup_lsn"]
    _assert_action_receipt(
        bootstrapped,
        action_id=f"standby_bootstrap:{seed['manifest_id']}",
        action_kind="standby_bootstrap",
        target=seed["manifest_id"],
        state="applied",
        node_id="standby-a",
    )

    seeding_slot = _slot_by_name(
        ha_cluster.primary.admin_get("/primary/status"), "standby-a"
    )
    assert seeding_slot["active"] is False
    blocked_stream = requests.post(
        f"{ha_cluster.primary.url}/internal/v1/standby/replication/start",
        headers=ha_cluster.primary.admin_headers(),
        json={
            "slot_name": "standby-a",
            "from_lsn": seed["backup_lsn"] + 1,
            "max_records": 1,
            "max_encoded_bytes": 1024 * 1024,
        },
        timeout=10,
    )
    assert blocked_stream.status_code == 409
    assert blocked_stream.text == "SlotSeeding"

    activated = ha_cluster.activate_seeded_slot(seed, bootstrapped)
    generation = f"seed-standby-a-{seed['backup_lsn']}"
    _assert_action_receipt(
        activated,
        action_id=f"seeded_slot_activate:{generation}",
        action_kind="seeded_slot_activate",
        target=generation,
        state="applied",
        node_id="primary-a",
    )
    assert activated["slot_name"] == "standby-a"
    assert int(activated["checkpoint_lsn"]) == seed["backup_lsn"]
    activated_slot = _slot_by_name(
        ha_cluster.primary.admin_get("/primary/status"), "standby-a"
    )
    assert activated_slot["active"] is True

    activated_retry = ha_cluster.activate_seeded_slot(seed, bootstrapped)
    _assert_action_receipt(
        activated_retry,
        action_id=f"seeded_slot_activate:{generation}",
        action_kind="seeded_slot_activate",
        target=generation,
        state="already_applied",
        node_id="primary-a",
    )

    ha_cluster.standby.restart()
    _wait_for_standby_applied(
        ha_cluster, seed["backup_lsn"], require_live_replication=True
    )

    return table_id


def _submit_recovery_batch(ha_cluster, table_name, inserts, *, deletes=()):
    batch = ha_cluster.primary.submit_batch_response(
        table_name,
        {"inserts": inserts, "deletes": list(deletes), "sync_level": "write"},
    )
    return _wait_for_batch_durability(ha_cluster, batch)


def test_standby_streams_public_writes_restarts_and_rejects_writes(
    ha_cluster: HACluster,
):
    table_name = "ha_standby_docs"
    table_id = _bootstrap_table_standby(ha_cluster, table_name)
    first_lsn, first_snapshot = _submit_recovery_batch(
        ha_cluster, table_name, INITIAL_ROWS
    )
    assert first_lsn >= 1
    assert first_snapshot["role"] == "standby"
    assert first_snapshot["received_lsn"] >= first_lsn
    assert first_snapshot["applied_lsn"] >= first_lsn
    assert first_snapshot["caught_up_to_received"] is True
    read_check = ha_cluster.standby.admin_post(
        "/read/check",
        {"consistency": "stale_ok", "required_lsn": first_lsn},
    )
    assert read_check["decision"]["action"] == "serve_standby"
    assert read_check["decision"]["serve_lsn"] >= first_lsn
    at_least_read_check = ha_cluster.standby.admin_post(
        "/read/check",
        {"consistency": "at_least_lsn", "required_lsn": first_lsn},
    )
    assert at_least_read_check["decision"]["action"] == "serve_standby"
    assert at_least_read_check["decision"]["consistency"] == "at_least_lsn"
    assert at_least_read_check["decision"]["serve_lsn"] >= first_lsn
    future_read_check = ha_cluster.standby.admin_post(
        "/read/check",
        {"consistency": "at_least_lsn", "required_lsn": first_lsn + 1},
    )
    assert future_read_check["decision"]["action"] == "wait_for_apply"
    assert future_read_check["decision"]["missing_lsn_count"] == 1
    primary_read_check = ha_cluster.standby.admin_post(
        "/read/check",
        {"consistency": "primary", "required_lsn": first_lsn},
    )
    assert primary_read_check["decision"]["action"] == "route_to_primary"
    assert primary_read_check["decision"]["serve_lsn"] is None
    first_doc = _wait_for_standby_lookup(ha_cluster, table_name, "doc:first")
    assert first_doc["title"] == "first"

    write_check = ha_cluster.standby.admin_post("/write/check", {"role": "standby"})
    assert write_check["decision"]["action"] == "reject_read_only_standby"

    ha_cluster.standby.restart()
    restarted_snapshot = _wait_for_standby_applied(
        ha_cluster, first_lsn, require_live_replication=True
    )
    assert restarted_snapshot["received_lsn"] >= first_lsn
    assert restarted_snapshot["applied_lsn"] >= first_lsn
    restarted_doc = _wait_for_standby_lookup(ha_cluster, table_name, "doc:first")
    assert restarted_doc["title"] == "first"

    with requests.Session() as session:
        assert_workload_state(
            session,
            f"{ha_cluster.primary.url}{DB_API_ROOT}",
            table_name,
            table_id,
            rows=INITIAL_ROWS,
        )

    second_lsn, second_snapshot = _submit_recovery_batch(
        ha_cluster, table_name, UPDATED_ROWS, deletes=DELETED_KEYS
    )
    assert second_lsn > first_lsn
    assert second_snapshot["received_lsn"] >= second_lsn
    assert second_snapshot["applied_lsn"] >= second_lsn
    second_read_check = ha_cluster.standby.admin_post(
        "/read/check",
        {"consistency": "stale_ok", "required_lsn": second_lsn},
    )
    assert second_read_check["decision"]["action"] == "serve_standby"
    assert second_read_check["decision"]["serve_lsn"] >= second_lsn
    second_doc = _wait_for_standby_lookup(ha_cluster, table_name, "doc:second")
    assert second_doc["title"] == "second"

    slot = _wait_for_primary_slot_applied(ha_cluster, "standby-a", second_lsn)
    assert slot["received_lsn"] >= second_lsn
    assert slot["applied_lsn"] >= second_lsn
    remote_write_status = ha_cluster.primary.admin_get(
        "/primary/status",
        sync_mode="remote_write",
        sync_selection="first",
        sync_required=1,
        sync_standby=["standby-a"],
    )
    remote_write = remote_write_status["snapshot"]["durability"]
    assert remote_write["status"] == "satisfied"
    assert remote_write["mode"] == "remote_write"
    assert remote_write["progress_lsn"] >= second_lsn
    assert remote_write["satisfied_count"] == 1

    remote_apply_status = ha_cluster.primary.admin_get(
        "/primary/status",
        sync_mode="remote_apply",
        sync_selection="first",
        sync_required=1,
        sync_standby=["standby-a"],
    )
    remote_apply = remote_apply_status["snapshot"]["durability"]
    assert remote_apply["status"] == "satisfied"
    assert remote_apply["mode"] == "remote_apply"
    assert remote_apply["progress_lsn"] >= second_lsn
    assert remote_apply["satisfied_count"] == 1

    blocked_commit = ha_cluster.primary.admin_post(
        "/commit/check",
        {
            "target_lsn": second_lsn,
            "sync_policy": _sync_policy("remote_apply", standby_name="missing-standby"),
        },
    )
    assert blocked_commit["gate"]["action"] == "wait_for_standby"
    assert blocked_commit["gate"]["durability"]["status"] == "would_block"
    assert blocked_commit["gate"]["durability"]["candidate_count"] == 0
    assert blocked_commit["gate"]["durability"]["required_count"] == 1

    failed_commit = ha_cluster.primary.admin_post(
        "/commit/check",
        {
            "target_lsn": second_lsn,
            "sync_policy": _sync_policy(
                "remote_apply",
                failure_policy="fail_closed",
                standby_name="missing-standby",
            ),
        },
    )
    assert failed_commit["gate"]["action"] == "reject"
    assert failed_commit["gate"]["durability"]["status"] == "fail_closed"

    stale_slot = ha_cluster.primary.admin_post(
        "/replication-slots",
        {"slot_name": "stale-standby", "initial_lsn": 0},
    )
    assert stale_slot["slot"]["slot_name"] == "stale-standby"
    retention_status = ha_cluster.primary.admin_get("/primary/status", max_lag_lsn=1)
    assert retention_status["snapshot"]["retention"]["reseed_recommended"] == 1
    retained_live_slot = _slot_by_name(retention_status, "standby-a")
    assert retained_live_slot["reseed_required"] is False
    retained_stale_slot = _slot_by_name(retention_status, "stale-standby")
    assert retained_stale_slot["reseed_required"] is True
    assert retained_stale_slot["status"] == "reseed_required"

    old_primary_slot = ha_cluster.primary.admin_post(
        "/replication-slots",
        {"slot_name": "primary-a", "initial_lsn": second_lsn},
    )
    assert old_primary_slot["slot"]["slot_name"] == "primary-a"

    fence_request = _promotion_fence_request(ha_cluster, second_lsn)
    fence = ha_cluster.standby.admin_post("/fence", fence_request)
    _assert_action_receipt(
        fence,
        action_id="fence_acquire:standby-a",
        action_kind="fence_acquire",
        target="standby-a",
        state="applied",
        node_id="standby-a",
    )
    assert fence["receipt"]["promoted_node_id"] == "standby-a"
    assert fence["receipt"]["old_primary_id"] == "primary-a"
    assert fence["receipt"]["parent_timeline_id"] == 1
    assert fence["receipt"]["parent_epoch"] == 1
    assert fence["receipt"]["new_timeline_id"] == 2
    assert fence["receipt"]["new_epoch"] == 2
    assert fence["receipt"]["required_lsn"] == second_lsn
    assert fence["receipt"]["observed_lsn"] == second_lsn
    assert fence["receipt"]["generation"] == fence_request["generation"]
    assert fence["receipt"]["forced"] is False
    assert fence["receipt"]["token"]

    assessment = ha_cluster.standby.admin_post(
        "/promotion/assess",
        {
            "required_lsn": second_lsn,
            "fencing_confirmed": False,
            "force": False,
            "use_current_fence": True,
        },
    )
    _assert_action_receipt(
        assessment,
        action_id="promotion_assess:standby-a",
        action_kind="promotion_assess",
        target="standby-a",
        state="assessed",
        node_id="standby-a",
    )
    assert assessment["assessment"]["can_promote"] is True
    assert assessment["assessment"]["fencing_confirmed"] is True
    assert assessment["assessment"]["mode"] == "safe"
    assert assessment["assessment"]["force"] is False
    assert assessment["assessment"]["requires_force"] is False

    promoted = ha_cluster.standby.admin_post("/promotion/current-fence", {})
    _assert_action_receipt(
        promoted,
        action_id="promotion:standby-a",
        action_kind="promotion",
        target="standby-a",
        state="applied",
        node_id="standby-a",
    )
    assert promoted["promotion"]["node_id"] == "standby-a"
    assert promoted["promotion"]["new_identity"]["timeline_id"] == 2
    assert promoted["promotion"]["new_identity"]["epoch"] == 2
    assert promoted["promotion"]["switch_lsn"] == second_lsn + 1
    assert promoted["promotion"]["forced"] is False
    assert promoted["promotion"]["data_loss_possible"] is False
    assert promoted["forced"] is False
    assert promoted["fence_generation"] == fence["receipt"]["generation"]
    assert promoted["fence_token"] == fence["receipt"]["token"]

    promoted_write_check = _wait_for_promoted_write_check(
        ha_cluster,
        {
            "role": "standby",
            "expected_identity": {
                **_identity(ha_cluster),
                "timeline_id": 2,
                "epoch": 2,
            },
        },
    )
    assert promoted_write_check["decision"]["role"] == "promoted_standby"
    assert promoted_write_check["decision"]["action"] == "open_promoted_primary"
    assert (
        promoted_write_check["decision"]["durable_lsn"]
        == promoted["promotion"]["switch_lsn"]
    )
    assert (
        promoted_write_check["decision"]["next_lsn"]
        == promoted["promotion"]["switch_lsn"] + 1
    )

    primary_fence = ha_cluster.primary.admin_post("/fence", fence_request)
    _assert_action_receipt(
        primary_fence,
        action_id="fence_acquire:standby-a",
        action_kind="fence_acquire",
        target="standby-a",
        state="applied",
        # Receipts identify the node-local endpoint that performed the action;
        # the promoted standby remains the separately asserted action target.
        node_id="primary-a",
    )
    assert primary_fence["receipt"]["promoted_node_id"] == "standby-a"
    fenced_write_check = ha_cluster.primary.admin_post(
        "/write/check",
        {"role": "primary", "expected_identity": _identity(ha_cluster)},
    )
    assert fenced_write_check["decision"]["role"] == "fenced_primary"
    assert fenced_write_check["decision"]["action"] == "reject_fenced_primary"

    with requests.Session() as session:
        assert_workload_state(
            session,
            f"{ha_cluster.standby.url}{DB_API_ROOT}",
            table_name,
            table_id,
            rows=UPDATED_ROWS,
            deleted_keys=DELETED_KEYS,
        )

    rejoin_request = {
        "node_id": "primary-a",
        "identity": _identity(ha_cluster),
        "last_lsn": second_lsn,
        "retained_from_lsn": 0,
        "allow_rewind_after_forced_promotion": False,
    }
    unfenced_rejoin = ha_cluster.primary.admin_post("/rejoin/assess", rejoin_request)
    _assert_action_receipt(
        unfenced_rejoin,
        action_id="rejoin_assess:primary-a",
        action_kind="rejoin_assess",
        target="primary-a",
        state="assessed",
        node_id="primary-a",
    )
    assert unfenced_rejoin["assessment"]["action"] == "reject_unfenced"
    assert unfenced_rejoin["assessment"]["reason"] == "no_fence"

    reseed_rejoin_request = {
        **rejoin_request,
        "retained_from_lsn": second_lsn + 1,
        "receipt": fence["receipt"],
    }
    rejoin_assessment = ha_cluster.primary.admin_post(
        "/rejoin/assess", reseed_rejoin_request
    )
    _assert_action_receipt(
        rejoin_assessment,
        action_id="rejoin_assess:primary-a",
        action_kind="rejoin_assess",
        target="primary-a",
        state="assessed",
        node_id="primary-a",
    )
    assert rejoin_assessment["assessment"]["action"] == "reseed"
    assert rejoin_assessment["assessment"]["reason"] == "parent_timeline_wal_expired"
    assert rejoin_assessment["assessment"]["former_node_id"] == "primary-a"
    assert rejoin_assessment["assessment"]["target_timeline_id"] == 2
    assert rejoin_assessment["assessment"]["target_epoch"] == 2
    assert rejoin_assessment["assessment"]["fork_lsn"] == second_lsn

    rejoin_reseed = ha_cluster.primary.admin_post(
        "/rejoin/reseed", reseed_rejoin_request
    )
    _assert_action_receipt(
        rejoin_reseed,
        action_id="rejoin_reseed:primary-a",
        action_kind="rejoin_reseed",
        target="primary-a",
        state="applied",
        node_id="primary-a",
    )
    assert rejoin_reseed["reseed"]["node_id"] == "primary-a"
    assert rejoin_reseed["reseed"]["slot_name"] == "primary-a"
    assert rejoin_reseed["reseed"]["reseed_required"] is True
    assert rejoin_reseed["reseed"]["base_backup_required"] is True
    post_reseed_status = ha_cluster.primary.admin_get("/primary/status")
    reseeded_old_primary_slot = _slot_by_name(post_reseed_status, "primary-a")
    assert reseeded_old_primary_slot["reseed_required"] is True
    assert reseeded_old_primary_slot["status"] == "reseed_required"

    rejected = ha_cluster.primary.batch_write_response(
        table_name,
        {"doc:old-primary": {"title": "must not commit"}},
    )
    assert rejected.status_code >= 400, rejected.text
    with pytest.raises(requests.HTTPError) as missing_old_primary_doc:
        # The fenced node is no longer authoritative. Ask explicitly for its
        # retained local generation to verify that the rejected write did not
        # reach storage; the default read-index mode must remain unavailable.
        ha_cluster.primary.lookup_key(
            table_name, "doc:old-primary", consistency="stale"
        )
    assert missing_old_primary_doc.value.response is not None
    assert missing_old_primary_doc.value.response.status_code == 404
    missing_promoted_primary_doc = _wait_for_promoted_primary_missing_lookup(
        ha_cluster,
        table_name,
        "doc:old-primary",
    )
    assert missing_promoted_primary_doc.status_code == 404

    # Promotion changes authority, but this in-process standby has not been
    # restarted as a primary with a replacement synchronous replica. Keep the
    # public mutation surface fail-closed until continuous replication exists.
    rejected_promoted_write = ha_cluster.standby.batch_write_response(
        table_name,
        {"doc:promoted": {"title": "must not commit without replication"}},
    )
    assert rejected_promoted_write.status_code == 503
    assert rejected_promoted_write.json() == {
        "error": "mutation is not continuously replicated while HA is active",
        "code": "ha_mutation_not_replicated",
        "surface": "document_batch",
    }
    missing_promoted_copy = _wait_for_promoted_primary_missing_lookup(
        ha_cluster,
        table_name,
        "doc:promoted",
    )
    assert missing_promoted_copy.status_code == 404
    with pytest.raises(requests.HTTPError) as missing_former_primary_copy:
        ha_cluster.primary.lookup_key(table_name, "doc:promoted", consistency="stale")
    assert missing_former_primary_copy.value.response is not None
    assert missing_former_primary_copy.value.response.status_code == 404


def _start_captured_standby(
    cluster: HACluster,
    capture,
    generation,
    binding,
    *,
    offline=False,
    stream_enabled=True,
):
    activated, target = cluster.materialize_captured_seed(
        capture, generation, "standby-a", binding
    )
    # Repeating activation must reuse the exact published generation.
    repeated = cluster.activate_captured_seed(
        capture, generation, "standby-a", binding, target
    )
    assert repeated["generation_path"] == activated["generation_path"]

    # The startup gate validates the receipt. Route the standalone process to
    # the activated catalog and replica data rather than an empty directory.
    live = target / activated["generation_path"]
    # A transferred public enrollment does not grant signing authority.
    for root in (Path(capture["content_root"]), cluster.root / "standby-staging", live):
        assert not list(root.rglob("root_signing_identity*.checkpoint*"))
    if os.name == "posix":
        assert (live / "metadata/local-metadata.json").stat().st_mode & 0o077 == 0
        staged = cluster.root / "standby-staging"
        files = [path for path in staged.rglob("*") if path.is_file()]
        metadata_name = (
            "standalone-metadata.afe"
            if "ANTFLY_STANDALONE_METADATA_KEYRING" in os.environ
            else "standalone-metadata.bin"
        )
        assert any(path.name == metadata_name for path in files)
        for path in files:
            assert path.stat().st_mode & 0o077 == 0, path
    (cluster.standby.node_root / "metadata").symlink_to(
        live / "metadata", target_is_directory=True
    )
    cluster.standby.extra_runtime_args += [
        "--replica-root-dir",
        str(live / "data/replicas"),
        "--replica-catalog-path",
        str(live / "data/catalog.txt"),
    ]
    startup = {
        "target_root": target,
        "generation": generation,
        "slot_name": "standby-a",
        "timeline_id": 1,
        "epoch": 1,
        **{key: value for key, value in binding.items() if key != "node_id"},
        **{
            key: activated[key]
            for key in (
                "capture_receipt_sha256",
                "materialized_receipt_sha256",
                "materialized_aggregate_sha256",
                "target_local_node_id",
                "target_replica_id",
            )
        },
    }
    cluster.standby.extra_runtime_args += cluster.cli_flags(
        {"hot_standby_startup_" + key: value for key, value in startup.items()}
    )
    if offline:
        # A retained release seed must be sufficient even when the
        # original primary and replication slot no longer exist.
        cluster.standby.start(enable_replication=False)
        return
    cluster.primary.admin_post(
        "/base-backups/activate",
        {
            key: activated[key]
            for key in (
                "slot_name",
                "generation",
                "manifest_id",
                "timeline_id",
                "checkpoint_lsn",
                "seed_receipt_sha256",
                "capture_receipt_sha256",
                "manifest_sha256",
                "aggregate_sha256",
            )
        },
    )
    cluster.standby.start(enable_replication=stream_enabled)
    checkpoint_lsn = int(activated["checkpoint_lsn"])
    _wait_for_standby_applied(
        cluster, checkpoint_lsn, require_live_replication=stream_enabled
    )
    return checkpoint_lsn


def _auth_ring(root, role):
    path = root / f"auth-{role}.json"
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(
        json.dumps(
            {
                "active": role,
                "keys": [{"id": role, "key": os.urandom(32).hex()}],
            }
        )
    )
    return path


def _audit_metadata_seed(binary, root, content, generation, ring):
    topology = json.loads((content / "TOPOLOGY.json").read_bytes())
    artifact = topology["standalone_metadata"]
    assert artifact["path"] == "standalone-metadata.afe"
    seed = content / artifact["path"]
    assert not (content / "standalone-metadata.bin").exists()
    wire = seed.read_bytes()
    assert wire.startswith(b"ANTFLYE\n")
    assert b"metadata_incarnation" not in wire
    assert len(wire) == artifact["size_bytes"]
    assert hashlib.sha256(wire).hexdigest() == artifact["sha256"]
    command = [binary, "storage", "verify-metadata-seed"]
    verify = [*command, seed, generation, ring]
    receipt = json.loads(
        subprocess.check_output(
            [*verify, "--max-input-bytes", str(len(wire))], timeout=30
        )
    )
    assert receipt["metadata_validated"] is True
    assert len(bytes.fromhex(receipt["checkpoint_sha256"])) == 32
    assert receipt["checkpoint_sha256"] != receipt["sha256"]
    assert receipt["manifest_bytes"] == 8 and receipt["payload_bytes"] > 0
    assert receipt["generation"] == generation
    assert receipt["sha256"] == artifact["sha256"]
    assert (
        receipt["key_dependency"]["member"]
        == hashlib.sha256(generation.encode()).hexdigest()
    )
    damaged = root / "corrupt.afe"
    damaged.write_bytes(wire[:-1] + bytes([wire[-1] ^ 1]))
    damaged.chmod(0o600)
    wrong = _auth_ring(root, "wrong")
    for args in (
        [*command, damaged, generation, ring],
        [*command, seed, "different-cut", ring],
        [*command, seed, generation, wrong],
        [*verify, "--max-input-bytes", str(len(wire) - 1)],
    ):
        failure = subprocess.run(args, capture_output=True, timeout=30)
        assert failure.returncode > 0 and not failure.stdout

    scripts = Path(__file__).resolve().parents[3] / "scripts"
    inventory = root / "metadata-inventory.json"
    inventory.write_bytes(
        subprocess.check_output(
            [sys.executable, "-m", "recovery.standby_inventory", content.parents[2]],
            cwd=scripts,
            timeout=30,
        )
    )
    (item,) = json.loads(inventory.read_bytes())["copies"]
    assert item["path"] == str(seed) and item["sha256"] == receipt["sha256"]
    result = subprocess.run(
        [
            sys.executable,
            scripts / "verify_retained_backup_keys.py",
            inventory,
            "--antfly",
            binary,
            "--require-key-descriptors",
            "--retiring-key",
            "metadata",
            "--standalone-metadata-keyring",
            ring,
        ],
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 1, (result.stdout, result.stderr)
    (row,) = json.loads(result.stdout)["copies"]
    assert row["status"] == "requires_key"
    assert row["metadata_validated"] is True
    assert row["checkpoint_sha256"] == receipt["checkpoint_sha256"]
    assert row["key_dependency"] == receipt["key_dependency"]
    assert row["topology_sha256"] == item["topology_sha256"]
    # Keep the metadata archive and its topology even if slot activation
    # releases the source generation before the stopped-directory audit.
    retained = root / "retained-metadata"
    destination = retained / "generations" / generation / "content"
    destination.mkdir(parents=True)
    for path in (seed, content / "TOPOLOGY.json"):
        shutil.copy2(path, destination / path.name)
    return retained, row


def test_standby_metadata_seed_activation_and_retirement(ha_cluster, monkeypatch):
    cluster = ha_cluster
    volume = cluster.verifier_volume
    ring = _auth_ring(volume[0] if volume else cluster.root, "metadata")
    monkeypatch.setenv("ANTFLY_STANDALONE_METADATA_KEYRING", str(ring))
    primary = cluster.primary
    table = "keyed_standby"
    primary.start(standalone_setup=True)
    # This table will reopen under HA, where local-only vector_store is unsupported.
    primary.create_table(table, storage={"dense_embeddings": "primary_lsm"})
    row = {"body": "before-capture"}
    primary.batch_write(table, {"seeded": row})
    primary.stop()
    cluster.configure_table_identity(shard_id=0, table_id=0)
    primary.start()
    assert primary.lookup_key(table, "seeded") == row
    generation = "protected-cut-1"
    binding = {
        "topology_id": "protected-standby",
        "topology_generation": 1,
        "node_id": cluster.standby.node_id,
        "target_pvc_name": "standby-data",
        "target_pvc_uid": "standby-data-incarnation-1",
    }
    capture = primary.admin_post(
        "/base-backups/capture",
        {"slot_name": "standby-a", "generation": generation, **binding},
    )
    content = Path(capture["content_root"])
    if volume:
        mount, offline, request = volume
        seed = content / "standalone-metadata.afe"
        assert ring.stat().st_dev != seed.stat().st_dev == cluster.root.stat().st_dev
        expected = file_sha256(ring)
        with offline():
            assert not ring.exists()
            refused = subprocess.run(
                [
                    primary.binary,
                    "storage",
                    "verify-metadata-seed",
                    seed,
                    generation,
                    ring,
                ],
                capture_output=True,
                timeout=30,
            )
            assert refused.returncode > 0 and not refused.stdout
        assert mount.is_mount() and file_sha256(ring) == expected
    retained, _ = _audit_metadata_seed(
        primary.binary, cluster.root, content, generation, ring
    )
    lsn = _start_captured_standby(cluster, capture, generation, binding)
    stores = []
    for node in (primary, cluster.standby):
        store = node.node_root / "metadata/local-state/metadata-apply-store"
        # The installed standby catalog is reached through a runtime symlink.
        # Register the actual physical generation for independent replay.
        stores.append(store.resolve(strict=True))
        assert (store / "directory.key").is_file()
        assert not any(
            b"metadata_incarnation" in table_file.read_bytes()
            for table_file in store.rglob("*.tbl")
        )
    assert _wait_for_standby_lookup(cluster, table, "seeded") == row
    cluster.standby.restart()
    _wait_for_standby_applied(cluster, lsn, require_live_replication=True)
    assert _wait_for_standby_lookup(cluster, table, "seeded") == row
    fence = _promotion_fence_request(cluster, lsn)
    primary.admin_post("/fence", fence)
    cluster.standby.admin_post("/fence", fence)
    result = cluster.standby.admin_post("/promotion/current-fence", {})
    assert result["promotion"]["data_loss_possible"] is False
    assert cluster.standby.lookup_key(table, "seeded") == row
    primary.stop()
    cluster.standby.stop()
    from retained_root import check_standby_metadata_retirement

    check_standby_metadata_retirement(
        primary.binary,
        cluster.root,
        retained,
        stores,
        ring,
        _auth_ring(ring.parent, "metadata-next"),
        generation=generation,
    )
    if volume:
        from encrypted_volumes import record_volume_evidence

        record_volume_evidence(request, metadata_key_remount=True)


def _audit_auth_seed(binary, root, seed, generation):
    wire = seed.read_bytes()
    assert wire.startswith(b"ANTFLYE\n")
    assert b"usermgr_users" not in wire
    assert not seed.with_suffix(".json").exists()
    digest = hashlib.sha256(wire).hexdigest()
    inventory = root / "seed-inventory.json"
    scripts = Path(__file__).resolve().parents[3] / "scripts"
    verifier = scripts / "verify_retained_backup_keys.py"
    assert seed.parents[3].name == "generations"
    inventory.write_bytes(
        subprocess.check_output(
            [sys.executable, "-m", "recovery.standby_inventory", seed.parents[4]],
            cwd=scripts,
            timeout=30,
        )
    )
    (item,) = json.loads(inventory.read_bytes())["copies"]
    assert item["path"] == str(seed)
    assert item["sha256"] == digest
    command = [
        sys.executable,
        verifier,
        inventory,
        "--antfly",
        binary,
        "--require-key-descriptors",
        "--retiring-key",
        "seed",
        "--auth-seed-keyring",
        root / "auth-seed.json",
    ]
    result = subprocess.run(command, capture_output=True, timeout=30)
    assert result.returncode == 1, (result.stdout, result.stderr)
    (row,) = json.loads(result.stdout)["copies"]
    assert row["status"] == "requires_key"
    assert row["topology_sha256"] == item["topology_sha256"]
    assert row["credentials_validated"] is True
    assert row["generation"] == generation
    assert (
        row["key_dependency"]["member"]
        == hashlib.sha256(generation.encode()).hexdigest()
    )
    return digest


def test_standby_auth_seed_offline_retirement(tmp_path):
    binary = os.getenv("ANTFLY_STORAGE_CONTRACT_BIN")
    if not binary:
        pytest.skip("requires antfly-storage-contract-bin")
    ring = _auth_ring(tmp_path, "seed")
    content = tmp_path.resolve() / "capture/generations/auth-seed-1/content"
    seed = content / "auth/auth-seed.afe"
    seed.parent.mkdir(parents=True)
    seed.write_bytes(
        subprocess.check_output(
            [binary, "storage", "fixture-auth-seed", ring], timeout=30
        )
    )
    (content / "TOPOLOGY.json").write_text(
        json.dumps(
            dict(
                format_version=4,
                generation="auth-seed-1",
                auth_enabled=True,
                auth_artifact=dict(
                    path="auth/auth-seed.afe",
                    size_bytes=seed.stat().st_size,
                    sha256=hashlib.sha256(seed.read_bytes()).hexdigest(),
                ),
            )
        )
    )
    _audit_auth_seed(binary, tmp_path, seed, "auth-seed-1")
    for generation, keyring in (
        ("wrong", ring),
        ("auth-seed-1", _auth_ring(tmp_path, "directory")),
    ):
        result = subprocess.run(
            [binary, "storage", "verify-auth-seed", seed, generation, keyring],
            capture_output=True,
            check=False,
            timeout=30,
        )
        assert result.returncode > 0 and not result.stdout

    for fault, expected in (
        ("generation", b"AuthSeedGenerationMismatch"),
        ("deletion", b"InvalidPortableAuthSeed"),
    ):
        invalid = tmp_path / f"{fault}.afe"
        invalid.write_bytes(
            subprocess.check_output(
                [binary, "storage", "fixture-auth-seed", ring, fault], timeout=30
            )
        )
        result = subprocess.run(
            [binary, "storage", "verify-auth-seed", invalid, "auth-seed-1", ring],
            capture_output=True,
            check=False,
            timeout=30,
        )
        assert result.returncode > 0 and not result.stdout
        assert expected in result.stderr


def _start_context_primary(cluster, monkeypatch, *, sources=()):
    for role in ("directory", "seed"):
        monkeypatch.setenv(
            f"ANTFLY_AUTH_{role.upper()}_KEYRING", str(_auth_ring(cluster.root, role))
        )
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    for node in (cluster.primary, cluster.standby):
        node.extra_runtime_args += ["--auth", "true"]
    # Native auth and enrichment declarations must be provisioned before HA.
    # Capture one publication in the seed and stream the remaining ones.
    cluster.primary.start(standalone_setup=True)
    api = AuthApi(cluster.primary.url + DB_API_ROOT, cluster.primary)
    assert _wait_for_admin_auth(api.auth_url)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for table in ("inputs", "outputs", *sources):
        api.create_table(
            table, {"num_shards": 1, "storage": {"dense_embeddings": "primary_lsm"}}
        )
    grants = [(table, "read") for table in ("inputs", "outputs", *sources)]
    _create_user(api, "filtered", grants)
    _create_user(api, "owner_only", [("outputs", "read")])
    _create_user(api, "both_tables", grants)
    api.put(
        "/auth/v1/users/filtered/row-filters/inputs", {"term": {"org": "permitted"}}
    )
    return api


def _setup_context_standby(cluster, monkeypatch, echo_generator):
    api = _start_context_primary(cluster, monkeypatch)
    api.put(
        "/tables/outputs/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "inputs", "key_from": "/source"},
                    "fields": ["title"],
                },
            },
        ),
    )
    return api


def _assert_standby_verifier(api, identity, *, nonadmin="both_tables"):
    path = "/store-roots/enrollment-status"
    _as(api, nonadmin, nonadmin)
    denied = api.request_raw("POST", path, json=identity, timeout=15)
    assert denied.status_code == 403, denied.text
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    blocked = api.request_raw("POST", "/store-roots/enroll", json={}, timeout=15)
    assert blocked.status_code == 503, blocked.text
    assert blocked.json()["code"] == "ha_mutation_not_replicated"
    assert api.post(path, identity) == identity
    other = dict(identity)
    other["pq_key_id"] = f"{int(identity['pq_key_id'], 16) ^ 1:064x}"
    rejected = api.request_raw("POST", path, json=other, timeout=15)
    assert rejected.status_code == 409, rejected.text
    assert "StoreRootEnrollmentChanged" in rejected.text


def _standby_verifier(primary):
    # Standalone has no separate metadata listener. Obtain the public
    # incarnation from this stopped single-root test fixture.
    assert primary.proc is None
    incarnations = {
        match.decode()
        for path in (primary.node_root / "metadata").rglob("*.tbl")
        for match in re.findall(
            rb'"metadata_incarnation":"([a-f0-9]{32})","node_id":1,"store_id":1,',
            path.read_bytes(),
        )
    }
    (incarnation,) = incarnations
    # The CLI may create a missing key during explicit enrollment. Require
    # first boot to have already created both keys before using this helper.
    replicas = primary.node_root / "replicas"
    for checkpoint in (
        "root_signing_identity.checkpoint",
        "root_signing_identity.v2.checkpoint",
    ):
        assert (replicas / checkpoint).is_file()
    proof = json.loads(
        subprocess.check_output(
            [
                primary.binary,
                "internal",
                "store-root",
                "prepare-pq-enrollment",
                "--replica-root-dir",
                str(primary.node_root / "replicas"),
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
    return proof["identity"]


def _strip_verifier_rows(checkpoint, incomplete):
    """Copy only non-enrollment frames, bounded independently of seed size."""
    removed = 0
    with (
        checkpoint.open("rb") as source,
        open(
            incomplete, "xb", opener=lambda path, flags: os.open(path, flags, 0o600)
        ) as target,
    ):
        target.write(source.read(8))
        while header := source.read(12):
            key_len, value_len = struct.unpack("<IQ", header)
            key = source.read(min(key_len, 128))
            remaining = key_len - len(key) + value_len
            if key_len == len(key) and re.fullmatch(
                rb"metadata:[0-9a-f]{16}:store-root-enrollment:[0-9a-f]{16}:[0-9a-f]{32}(:mldsa87)?",
                key,
            ):
                source.seek(remaining, os.SEEK_CUR)
                removed += 1
                continue
            target.write(header)
            target.write(key)
            while remaining:
                chunk = source.read(min(BLOCK, remaining))
                assert chunk, "truncated seed frame"
                target.write(chunk)
                remaining -= len(chunk)
        assert source.tell() == checkpoint.stat().st_size
    return removed


def _check_repaired_seed(binary, checkpoint, archive, saved):
    """Run the retirement verifier against the actual repaired standby pair."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery.authority import pin_file
        from recovery.generations import current_generations
        from recovery.standby import validate_pin, verify_standby

    row = dict(
        ref="captured",
        checkpoint=str(checkpoint),
        archive=str(archive),
        checkpoint_sha256=saved["checkpoint_sha256"],
        archive_sha256=saved["output_sha256"],
        enrollments=saved["enrollments"],
        pq_verifiers=saved["pq_verifiers"],
    )
    raw = json.dumps(dict(version=1, copies=[row])).encode()
    pin = dict(
        refs=[row["ref"]],
        path=checkpoint.parent / "inventory.json",
        sha256=hashlib.sha256(raw).hexdigest(),
        antfly_sha256=file_sha256(Path(binary)).hex(),
    )
    observed = []

    def observe(path):
        pins = pin_file(path)
        observed.extend(pins)
        return pins

    validate_pin(pin)
    report = verify_standby(pin, raw, binary, observe)
    assert current_generations(observed)
    assert report["status"] == "verified" and report["copy_count"] == 1


def _recover_captured_verifiers(cluster, capture):
    """Reassemble a seed using only the original manifest and public archive."""
    root = Path(capture["content_root"])
    artifact = json.loads((root / "TOPOLOGY.json").read_text())["standalone_metadata"]
    assert artifact["path"] == "standalone-metadata.bin"
    pin = artifact["sha256"]
    checkpoint = root / artifact["path"]
    if os.name == "posix":
        for path in root.rglob("*"):
            if path.is_file():
                assert path.stat().st_mode & 0o077 == 0, path
    volume = cluster.verifier_volume
    archive = (volume[0] if volume else cluster.root) / "public.afver"
    incomplete = cluster.root / "incomplete.bin"
    storage = [cluster.primary.binary, "storage"]

    def invoke(action, *args):
        return json.loads(
            subprocess.check_output([*storage, action, *args, pin], timeout=30)
        )

    saved = invoke("archive-checkpoint-verifiers", checkpoint, archive)
    assert saved["checkpoint_sha256"] == pin
    if os.name == "posix":
        assert archive.stat().st_mode & 0o077 == 0
    assert saved["enrollments"] > 0
    assert saved["pq_verifiers"] == 1
    # Drop only the enrollment and public key frames, leaving policy and
    # application rows untouched. Never edit the authoritative capture.
    removed = _strip_verifier_rows(checkpoint, incomplete)
    assert removed == saved["enrollments"] + saved["pq_verifiers"]
    if volume:
        mount, offline, request = volume
        assert (
            checkpoint.stat().st_dev
            == cluster.root.stat().st_dev
            != archive.stat().st_dev
        )
        with offline():
            assert not archive.exists()
            unavailable = cluster.root / "unavailable.bin"
            for command, extra in (
                ("verify-checkpoint-verifiers", ()),
                ("restore-checkpoint-verifiers", (unavailable,)),
            ):
                refused = subprocess.run(
                    [*storage, command, incomplete, archive, *extra, pin],
                    capture_output=True,
                    timeout=30,
                )
                assert refused.returncode > 0 and not refused.stdout
                assert not unavailable.exists()
                assert not list(cluster.root.glob("unavailable.bin.partial-*"))
        assert mount.is_mount() and file_sha256(archive).hex() == saved["output_sha256"]
    destination = cluster.root / "recovered-content"
    shutil.copytree(root, destination, ignore=shutil.ignore_patterns(artifact["path"]))
    output = destination / artifact["path"]
    preview = invoke("verify-checkpoint-verifiers", incomplete, archive)
    assert not output.exists()
    repaired = invoke("restore-checkpoint-verifiers", incomplete, archive, output)
    assert preview == repaired
    assert repaired["restored_rows"] == removed
    assert_same_contents(output, checkpoint)
    if volume:
        from encrypted_volumes import record_volume_evidence

        assert output.stat().st_dev == checkpoint.stat().st_dev != archive.stat().st_dev
        _check_repaired_seed(cluster.primary.binary, output, archive, saved)
        record_volume_evidence(request, verifier_remount=True)
    return {**capture, "content_root": str(destination)}


def test_released_auth_store_upgrade(pinned_plaintext_writer, ha_cluster, monkeypatch):
    """Upgrade real auth metadata without retaining any credential fixtures."""
    node = ha_cluster.primary
    current = node.binary
    node.binary = pinned_plaintext_writer
    node.extra_runtime_args.extend(["--auth", "true"])
    password = os.urandom(24).hex()
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", password)
    node.start(standalone_setup=True)
    api = AuthApi(node.url + DB_API_ROOT, node)
    _as(api, "admin", password)
    api.create_table(
        "docs", {"num_shards": 1, "storage": {"dense_embeddings": "primary_lsm"}}
    )
    rows = {
        name: {"body": os.urandom(24).hex(), "tenant": name} for name in ("old", "new")
    }
    api.batch_write("docs", {"inserts": rows, "sync_level": "full_index"})
    user = "/auth/v1/users/fixture-reader"
    api.post(
        user,
        {
            "password": os.urandom(24).hex(),
            "initial_policies": [
                {"resource": "docs", "resource_type": "table", "type": "read"}
            ],
        },
    )
    policy = f"{user}/row-filters/docs"
    api.put(policy, {"term": {"tenant": "old"}})
    key = api.post(f"{user}/api-keys", {"name": "released"})
    bearer = f"Bearer {key['encoded']}"

    def check_read(visible, hidden):
        api.s.headers["Authorization"] = bearer
        assert api.get("/auth/v1/me")["username"] == "fixture-reader"
        assert api.lookup_key("docs", visible) == rows[visible]
        rejected = api.request_raw("GET", lookup_key_path("docs", hidden))
        assert rejected.status_code == 404
        assert rows[hidden]["body"] not in rejected.text
        denied = api.request_raw(
            "POST", "/tables/docs/batch", json={"inserts": {"forbidden": rows[visible]}}
        )
        assert denied.status_code == 403

    check_read("old", "new")
    node.stop()
    monkeypatch.delenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD")
    node.binary = current
    node.start(standalone_setup=True)
    check_read("old", "new")
    _as(api, "admin", password)
    # Hand the restriction to an inherited role without an unrestricted
    # interval. The existing bearer must observe every ownership change.
    role = "role:fixture-region"
    subject = f"/auth/v1/subjects/{role}"
    inherited = f"{subject}/row-filters/docs"
    api.put(inherited, {"term": {"tenant": "old"}})
    api.post(f"{user}/roles", {"role": role})
    assert api.get(f"{user}/roles") == [role]
    api.delete(policy)
    assert api.request_raw("GET", policy, timeout=30).status_code == 404
    assert api.get(f"{user}/row-filters") == []
    check_read("old", "new")
    _as(api, "admin", password)
    replacement = {"term": {"tenant": "new"}}
    api.put(inherited, replacement)
    check_read("new", "old")
    node.stop()
    node.start(standalone_setup=True)
    check_read("new", "old")
    _as(api, "admin", password)
    assert api.get(inherited)["filter"] == replacement
    assert [item["filter"] for item in api.get(f"{subject}/row-filters")] == [
        replacement
    ]
    # Reinstall the same predicate after a delete. A stale in-memory copy
    # must not cause a no-op that silently drops the restriction on restart.
    api.put(policy, replacement)
    api.delete(policy)
    api.put(policy, replacement)
    api.delete(inherited)
    assert api.get(f"{subject}/row-filters") == []
    assert api.get(policy)["filter"] == replacement
    node.stop()

    node.start(standalone_setup=True)
    check_read("new", "old")
    _as(api, "admin", password)
    api.delete(f"{user}/api-keys/{key['key_id']}")
    api.s.headers["Authorization"] = bearer
    assert api.request_raw("GET", "/auth/v1/me").status_code == 401
    node.stop()
    node.start(standalone_setup=True)
    assert api.request_raw("GET", "/auth/v1/me").status_code == 401
    _as(api, "admin", password)
    assert api.lookup_key("docs", "old") == rows["old"]


@pytest.mark.parametrize("storage_mode", ["document", "relational"])
def test_released_plaintext_standby_verifier_upgrade(
    pinned_plaintext_writer, ha_cluster, monkeypatch, storage_mode
):
    """Recover the released seed and reopen the promoted writer without its upstream."""
    from dataclasses import replace

    import test_replication_conformance as replication
    from encryption_qualification import VOTER_TEXT_INDEX, Workload, assert_index_rows
    from standby_migration import _assert_index, _assert_rows
    from standby_qualification import _standby_rows

    cluster = ha_cluster
    if not cluster.verifier_volume:
        pytest.skip("requires two disposable encrypted volumes")
    monkeypatch.setenv("TMPDIR", str(cluster.root))
    primary = cluster.primary
    current = primary.binary
    primary.binary = pinned_plaintext_writer
    primary.start()
    workload = Workload(storage_mode, table="historical")
    table = workload.table
    primary.create_table(
        table,
        schema=workload.definition().get("schema"),
        storage={"dense_embeddings": "primary_lsm"},
    )
    primary.batch_write(table, workload.rows)
    _assert_rows(primary, workload)
    binding = {
        "topology_id": "released",
        "topology_generation": 1,
        "node_id": cluster.standby.node_id,
        "target_pvc_name": "standby-data",
        "target_pvc_uid": "standby-before-upgrade",
    }

    def capture(generation, target):
        return primary.admin_post(
            "/base-backups/capture",
            {"slot_name": "standby-a", "generation": generation, **target},
            timeout_s=60,
            request_timeout_s=60,
        )

    old = capture("released-seed", binding)
    # Release only this fixture's slot. A later capture cannot reuse a
    # live reservation, and the retained seed must work without it.
    primary._check(
        primary._request(
            "DELETE",
            f"{primary.url}{HA_ADMIN_ROOT}/replication-slots/standby-a",
            headers=primary.admin_headers(),
            timeout=10,
        )
    )
    primary.stop()
    content = Path(old["content_root"])
    artifact = json.loads((content / "TOPOLOGY.json").read_bytes())[
        "standalone_metadata"
    ]
    assert artifact["path"] == "standalone-metadata.bin"
    checkpoint = content / artifact["path"]
    assert file_sha256(checkpoint).hex() == artifact["sha256"]
    # The released standalone writer did not enroll store roots. Its
    # checkpoint can be restored but cannot authorize key retirement.
    rejected = cluster.root / "empty.afver"
    result = subprocess.run(
        [
            current,
            "storage",
            "archive-checkpoint-verifiers",
            checkpoint,
            rejected,
            artifact["sha256"],
        ],
        check=False,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode > 0 and not rejected.exists(), result.stdout
    assert b"InvalidVerifierArchive" in result.stderr, result.stderr
    historical = HACluster(current, workspace=cluster.root)
    try:
        _start_captured_standby(historical, old, "released-seed", binding, offline=True)
        _standby_rows(historical, workload)
    finally:
        historical.close()

    def check_index(node, image, *, hot_standby=False):
        if image.mode == "relational":
            _assert_index(node, image, hot_standby=hot_standby)
            return
        # This seed carries the released table's default full-text index.
        # Only the current-writer migration fixture creates recovery_text.
        assert_index_rows(
            requests.post,
            f"{node.url}{DB_API_ROOT}/tables/{image.table}",
            image.rows,
            schema_version=None,
            text_index=VOTER_TEXT_INDEX,
        )

    # v0.3.12 HA rejects POST /rows/query. Verify both released indexes
    # through a cold standalone maintenance open before upgrading the writer.
    primary.start(standalone_setup=True)
    check_index(primary, workload)
    primary.stop()

    primary.binary = current
    primary.start(standalone_setup=True)
    _assert_rows(primary, workload)
    check_index(primary, workload)
    primary.stop()
    identity = _standby_verifier(primary)
    assert identity["pq_key_id"]
    # Preserve a candidate write in the seed as well as a later RemoteApply
    # write. Bind the original public enrollment across the HA restart.
    primary.start()
    primary.batch_write(table, {"upgraded": workload.later})
    workload = Workload(
        storage_mode, table=table, rows=workload.rows | {"upgraded": workload.later}
    )
    _assert_rows(primary, workload)
    successor = dict(binding, target_pvc_uid="standby-after-upgrade")
    upgraded = capture("upgraded-seed", successor)
    repaired = _recover_captured_verifiers(cluster, upgraded)
    seed_lsn = _start_captured_standby(cluster, repaired, "upgraded-seed", successor)
    # Enroll the first standby before requiring its RemoteApply ACK.
    # A schema replay at primary startup can itself require that ACK, so
    # waiting for the first client write to seed the slot would deadlock.
    _wait_for_primary_slot_applied(cluster, "standby-a", seed_lsn)
    primary.stop()
    assert _standby_verifier(primary) == identity
    cluster.configure_table_identity(shard_id=0, table_id=0)
    primary.start()
    resumed = max(seed_lsn, _primary_lsn(cluster))
    _wait_for_standby_applied(cluster, resumed, require_live_replication=True)
    _wait_for_primary_slot_applied(cluster, "standby-a", resumed)
    _assert_rows(primary, workload)
    _standby_rows(cluster, workload)
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        url = primary.url + DB_API_ROOT
        # The seed covers the whole instance. Identified writes still use
        # the table's real group, independent of the zero-valued HA shard.
        group = replication._public_group(session, url, table)
        backend = replication.ReplicationBackend(
            "hot_standby", cluster, session, url, table, group
        )
        key = "released-standby-upgrade"
        change = {"later": workload.later}
        batch = {"sync_level": "write", "inserts": change}
        expected = {
            "status": "committed",
            "inserted": 1,
            "deleted": 0,
            "transformed": 0,
        }
        response = backend.batch(batch, key=key)
        lsn, _ = _wait_for_batch_durability(cluster, response)
        assert lsn > resumed
        # A reply can precede the durable RemoteApply ACK. Leave the first
        # retry for the cold promoted writer even when that reply was pending.
        if response.status_code != 503:
            assert response.status_code == 201, response.text
            assert response.json() == expected
        policy = primary.admin_get(
            "/primary/status",
            sync_mode="remote_apply",
            sync_selection="first",
            sync_required=1,
            sync_standby=["standby-a"],
        )["snapshot"]["durability"]
        assert policy["status"] == "satisfied" and policy["mode"] == "remote_apply"
        assert policy["progress_lsn"] >= lsn and policy["satisfied_count"] == 1
        committed = backend.lookup("later")
        assert committed[0] == workload.later
        _standby_rows(cluster, workload, include_later=True)
        backend.api_url = replication._promote_applied_standby(
            cluster, table, acknowledged_lsn=lsn
        )
        promoted = replace(workload, rows=workload.rows | change)

        def check_promoted():
            assert replication._public_group(session, backend.api_url, table) == group
            _assert_rows(cluster.standby, promoted)
            assert backend.lookup("later") == committed
            check_index(cluster.standby, promoted, hot_standby=True)

        check_promoted()
        # Reopen both fences, replay this exact receipt and refuse a fresh
        # mutation while the replacement synchronous replica is absent.
        fence = cluster.standby.admin_get("/fence/current")["receipt"]
        replication._restart_promoted_receipt(
            backend,
            monkeypatch,
            fence["required_lsn"],
            key,
            batch,
            expected,
            writer_lsn=_promoted_writer_lsn(cluster.standby, fence),
        )
        check_promoted()
    assert file_sha256(checkpoint).hex() == artifact["sha256"]


def _revoke_during_rerank(
    api, server, token, query, revoke_source, *, delete_key=False
):
    # A pending request has already authenticated. A fresh request must
    # reject a deleted credential before it reaches the reranker.
    headers = {"Authorization": f"Bearer {token['encoded']}"}

    def rank():
        return requests.post(
            api.url + "/tables/outputs/query", headers=headers, json=query, timeout=30
        )

    admitted = rank()
    assert admitted.status_code == 200, admitted.text
    result = admitted.json()["responses"][0]
    assert result["profile"]["reranker"]["documents_reranked"] > 0
    changed = Future()

    def revoke():
        server.before_reply = None
        try:
            revoke_source()
        except Exception as exc:
            # Propagate the actual mutation error across the HTTP worker
            # boundary rather than losing it to a reranker disconnect.
            changed.set_exception(exc)
        else:
            changed.set_result(None)

    server.before_reply = revoke
    try:
        blocked = rank()
    finally:
        server.before_reply = None
    assert changed.done(), blocked.text
    changed.result()
    before = server.requests_received
    for response, status in ((blocked, 403), (rank(), 401 if delete_key else 403)):
        assert response.status_code == status, response.text
        for marker in (
            '"hits"',
            '"total"',
            '"profile"',
            '"aggregations"',
            '"buckets"',
            '"_highlights"',
            "seeded",
            "protected",
            "moon",
        ):
            assert marker not in response.text, response.text
    assert server.requests_received == before
    return result


def _seed_context_standby(
    cluster,
    monkeypatch,
    api,
    projection,
    *,
    sources=(),
    extra_grants=(),
    revoke_during=None,
):
    # Revoke after a successful read. Both the seed and subsequent replay
    # must respect loss of the inputs grant while outputs remains readable.
    grants = [(table, "read") for table in ("inputs", "outputs", *sources)]
    _create_user(api, "revoked", [*grants, *extra_grants])
    inherited = api.post("/auth/v1/users/revoked/api-keys", {"name": "inherited"})
    keys = "/auth/v1/users/both_tables/api-keys"
    retired = api.post(keys, {"name": "retired"})
    _as(api, "revoked", "revoked")
    assert _wait_until(lambda: "_artifacts" in projection(api, "seeded"))
    for key in (inherited, retired):
        api.s.headers["Authorization"] = f"Bearer {key['encoded']}"
        assert "_artifacts" in projection(api, "seeded")
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.delete(f"{keys}/{retired['key_id']}")

    def revoke_source():
        revoked = api.request_raw(
            "DELETE",
            "/auth/v1/users/revoked/permissions?resource=inputs&resourceType=table",
        )
        assert revoked.status_code == 204, revoked.text

    if revoke_during is None:
        revoke_source()
    else:
        revoke_during(inherited, revoke_source)

    def check_revoked(client, denied):
        # A deleted key cannot read even the public projection, although
        # its owner still has both grants. The other key remains usable
        # and inherits the loss of access to the remote producer input.
        client.s.headers["Authorization"] = f"Bearer {retired['encoded']}"
        response = client.request_raw(
            "GET", "/tables/outputs/documents/seeded?fields=body,_artifacts"
        )
        assert response.status_code == 401, response.text
        assert "protected" not in response.text and '"body"' not in response.text
        client.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
        denied(client)
        _as(client, "revoked", "revoked")
        denied(client)

    def denied_seed(client):
        assert projection(client, "seeded") == {"body": "seeded"}

    check_revoked(api, denied_seed)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    cluster.primary.stop()
    monkeypatch.delenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD")
    identity = _standby_verifier(cluster.primary)
    cluster.configure_table_identity(shard_id=0, table_id=0)
    cluster.primary.start()
    assert _wait_for_admin_auth(api.auth_url)
    binding = {
        "topology_id": "auth-cluster",
        "topology_generation": 1,
        "node_id": cluster.standby.node_id,
        "target_pvc_name": "standby-data",
        "target_pvc_uid": "standby-data-incarnation-1",
    }
    generation = "auth-seed-1"
    capture = cluster.primary.admin_post(
        "/base-backups/capture",
        {"slot_name": "standby-a", "generation": generation, **binding},
    )
    content = Path(capture["content_root"])
    topology = json.loads((content / "TOPOLOGY.json").read_text())
    assert topology["format_version"] == 5
    assert topology["minimum_artifact_journal_reader"] == 65
    artifact = topology["auth_artifact"]
    assert artifact["path"] == "auth/auth-seed.afe"
    seed = content / artifact["path"]
    assert artifact["size_bytes"] == seed.stat().st_size
    assert artifact["sha256"] == _audit_auth_seed(
        cluster.primary.binary, cluster.root, seed, generation
    )
    _assert_standby_verifier(api, identity)
    capture = _recover_captured_verifiers(cluster, capture)
    _start_captured_standby(cluster, capture, generation, binding)
    return identity, check_revoked


def _authenticated_promoted_writer(cluster, identity):
    promoted = AuthApi(cluster.standby.url + DB_API_ROOT, cluster.standby)
    assert _wait_for_admin_auth(promoted.auth_url)
    # Keep the account that owns the two retained-page keys cold. The
    # independent seeded user still has read access but cannot enroll roots.
    _assert_standby_verifier(promoted, identity, nonadmin="revoked")
    return promoted


def _promote_context_standby(cluster, lsn, identity):
    from test_replication_conformance import _promote_applied_writer

    receipt = _promote_applied_writer(cluster, acknowledged_lsn=lsn)
    return _authenticated_promoted_writer(cluster, identity), receipt


def _wait_for_promoted_primary_snapshot(
    standby, *, timeout_s=HA_TRANSITION_RETRY_TIMEOUT_S
):
    # The durable write decision can precede adoption of the live primary.
    # Only retry that startup window. The first snapshot is the proof, even
    # if it exposes a different timeline or an unexpected WAL position.
    deadline = time.monotonic() + timeout_s
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            response = standby.admin_get_response(
                "/primary/status", request_timeout_s=min(10.0, remaining)
            )
        except ConnectionRefusedError:
            pass
        except requests.ConnectionError as error:
            # Requests wraps urllib3's MaxRetryError. Its reason carries
            # the underlying socket failure, not just the diagnostic text.
            inner = error.args[0] if error.args else error
            reason = getattr(inner, "reason", inner)
            if not isinstance(reason, ConnectionRefusedError) and not isinstance(
                getattr(reason, "__cause__", None), ConnectionRefusedError
            ):
                raise
        else:
            if not (
                response.status_code == 409
                and response.content == b"PrimaryUnavailable"
            ):
                document = standby._check(response)
                assert response.status_code == 200
                return document["snapshot"]
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(HA_TRANSITION_RETRY_INTERVAL_S, remaining))
    raise AssertionError("promoted primary status unavailable before the deadline")


def _promoted_writer_lsn(standby, receipt):
    # The switch is immutable. Statements on the new timeline can advance
    # its WAL before the crash. Reopen exactly that observed writer prefix.
    snapshot = _wait_for_promoted_primary_snapshot(standby)
    assert snapshot["identity"] == receipt["identity"]
    current = snapshot["current_lsn"]
    assert type(current) is int and current >= receipt["required_lsn"] + 1
    return current


def _rewrap_promoted_auth(cluster):
    """Change only the stopped writer's auth envelope. The former primary still needs its key."""
    previous = Path(os.environ["ANTFLY_AUTH_DIRECTORY_KEYRING"])
    successor = _auth_ring(cluster.root, "directory-promoted")
    former, writer = (
        (node.node_root / "metadata" / "auth").resolve(strict=True)
        for node in (cluster.primary, cluster.standby)
    )
    assert not writer.samefile(former)
    command = [cluster.standby.binary, "storage"]

    def verify(root, ring, *, unavailable=False):
        result = subprocess.run(
            [*command, "verify-auth-store", root, ring],
            capture_output=True,
            timeout=60,
        )
        if unavailable:
            assert result.returncode > 0 and not result.stdout
            assert b"Unavailable" in result.stderr
            return
        result.check_returncode()
        report = json.loads(result.stdout)
        directory = report["directory"]
        assert directory["key_dependency"]["member"] == report["owner"]
        assert directory["sha256"] == file_sha256(root / "directory.key").hex()
        return report

    before = verify(writer, previous)
    assert before["directory"]["wrapping_key_id"] == "directory"
    assert before["user_records"] > 0 and before["policy_records"] > 0
    subprocess.run(
        [
            *command,
            "rewrap-directory-primary",
            writer,
            before["owner"],
            previous,
            successor,
        ],
        check=True,
        capture_output=True,
        timeout=60,
    )
    verify(writer, previous, unavailable=True)
    after = verify(writer, successor)
    for field in ("owner", "user_records", "policy_records"):
        assert after[field] == before[field]
    assert after["directory"]["store_id"] == before["directory"]["store_id"]
    assert after["directory"]["sha256"] != before["directory"]["sha256"]
    assert after["directory"]["wrapping_key_id"] == "directory-promoted"
    retained = verify(former, previous)
    assert retained["directory"]["wrapping_key_id"] == "directory"
    assert retained["directory"]["store_id"] != after["directory"]["store_id"]
    verify(former, successor, unavailable=True)
    return successor


def _restart_promoted_statement_writer(cluster, receipt, identity, monkeypatch):
    """Reopen the persisted promotion with no upstream or warm auth cache."""
    from test_replication_conformance import _assert_recovered_writer

    primary, standby = cluster.primary, cluster.standby

    def check_fence(node):
        current = node.admin_get("/fence/current")
        assert current["held"] is True and current["receipt"] == receipt

    tail = receipt["required_lsn"]
    check_fence(primary)
    check_fence(standby)
    assert _primary_lsn(cluster) == tail

    before_restart = _promoted_writer_lsn(standby, receipt)

    primary.stop()
    standby.stop()
    successor = _rewrap_promoted_auth(cluster)
    monkeypatch.setenv("ANTFLY_AUTH_DIRECTORY_KEYRING", str(successor))
    standby.start()
    _assert_recovered_writer(cluster, receipt["identity"], tail)
    check_fence(standby)
    assert _promoted_writer_lsn(standby, receipt) == before_restart
    return _authenticated_promoted_writer(cluster, identity)


def _check_promoted_source_revocation(client, verify, denied, check_revoked):
    verify(client)
    check_revoked(client, denied)
    # An unreplicated auth mutation must leave the promoted policy intact.
    _as(client, "admin", AUTH_BOOTSTRAP_PASSWORD)
    grant = client.request_raw(
        "POST",
        "/auth/v1/users/revoked/permissions",
        json={"resource": "inputs", "resource_type": "table", "type": "read"},
    )
    assert grant.status_code == 503, grant.text
    assert grant.json()["code"] == "ha_mutation_not_replicated"
    assert grant.json()["surface"] == "auth_permission"
    check_revoked(client, denied)


def _answer_request(generator, query, stream):
    return {
        "query": "summarize the results",
        "stream": stream,
        "generator": {
            "provider": "openai",
            "model": "gpt-4.1",
            "url": generator.url,
            "api_key": "fixture-key",
        },
        "steps": {"generation": {}},
        "queries": [{"table": "outputs", **query}],
    }


def _answer_response(answer):
    return json.dumps(
        {
            "choices": [{"message": {"role": "assistant", "content": answer}}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 10},
        }
    ).encode()


@pytest.fixture
def check_retrieval(request):
    """Observe the model boundary independently of the enrichment provider."""
    from test_context_sources import EchoGenerator

    generator = EchoGenerator()
    request.addfinalizer(generator.stop)
    prompts = []
    answer = "restricted standby answer"

    def reply(payload):
        prompts.append(json.dumps(payload))
        return _answer_response(answer)

    generator.reply = reply

    def check(client, query, ids, *, allowed):
        for stream in (False, True):
            before = len(prompts)
            response = client.request_raw(
                "POST",
                "/agents/retrieval",
                timeout=30,
                json=_answer_request(generator, query, stream),
            )
            assert not generator.errors
            content = response.text
            if not allowed:
                assert len(prompts) == before
                if stream and response.status_code == 200:
                    assert "event: error" in content and '"Forbidden"' in content
                else:
                    assert response.status_code == 403, content
                for marker in (
                    *ids,
                    answer,
                    "event: hit",
                    "event: generation",
                    "event: done",
                ):
                    assert marker not in content, content
                continue
            assert response.status_code == 200, content
            assert len(prompts) == before + 1, content
            for identity in ids:
                assert "id=" + identity in prompts[-1], prompts[-1]
            if stream:
                assert response.headers["Content-Type"].startswith("text/event-stream")
                assert "event: hit" in content and "event: generation" in content
                assert answer in content and "event: done" in content
                assert "event: error" not in content
            else:
                assert response.json()["generation"] == answer

    return check


def _confirm_answer_withdrawal(cluster, api, keys, key_id, before, response):
    """Reconcile one in-flight withdrawal only after its answer was withheld."""
    pending = response.status_code == 503 and response.json() == {
        "code": "key_withdrawal_outcome_unknown"
    }
    assert pending or response.status_code == 204, response.text
    committed = _primary_lsn(cluster)
    assert committed > before
    if not pending:
        _wait_for_standby_applied(cluster, committed)
        return

    # A timeout can follow the local delete but precede the RemoteApply ACK.
    # Never issue another mutation if the original key is still present.
    assert all(key["key_id"] != key_id for key in api.get(keys))
    deadline = time.monotonic() + 20.0
    _wait_for_standby_applied(
        cluster,
        committed,
        require_live_replication=True,
        timeout_s=max(0.0, deadline - time.monotonic()),
    )
    _wait_for_primary_slot_applied(
        cluster, "standby-a", committed, timeout_s=max(0.0, deadline - time.monotonic())
    )
    # An absent key takes the server's confirmAbsent path. A second successful
    # mutation or a new WAL record cannot confirm the original withdrawal.
    confirmed = api.request_raw("DELETE", f"{keys}/{key_id}", timeout=60)
    assert confirmed.status_code == 404, confirmed.text
    assert confirmed.text == "not found"
    assert _primary_lsn(cluster) == committed


class _PendingAnswers:
    """Seed live keys, then withdraw each one while its answer is pending."""

    path = "/auth/v1/users/both_tables/api-keys"
    answer = "withheld generation after seed"

    def __init__(self, request, api, *, buffered, streaming, research=False):
        from test_context_sources import EchoGenerator

        self.generator = EchoGenerator()
        request.addfinalizer(self.generator.stop)
        self.request = request
        self.api = api
        self.bodies = {
            ("retrieval", stream): _answer_request(self.generator, query, stream)
            for stream, query in ((False, buffered), (True, streaming))
        }
        if research:
            for stream in (False, True):
                body = _answer_request(self.generator, {}, stream)
                del body["steps"]
                body["interactive"] = True
                self.bodies["research", stream] = body
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        self.tokens = {
            call: api.post(self.path, {"name": f"pending-{call[0]}-{call[1]}"})
            for call in self.bodies
        }

    def submit(self, client, call):
        # Keep the admin session available for the generator callback.
        return requests.post(
            client.url + "/agents/" + call[0],
            headers={"Authorization": f"Bearer {self.tokens[call]['encoded']}"},
            json=self.bodies[call],
            timeout=60,
        )

    def check_research_resume(self, client, token, *, prior=None, withdrawn=None):
        """A signed plan belongs to the effective read scope that created it."""
        calls = 0
        question = "Which source should the report use?"

        def reply(_payload):
            nonlocal calls
            calls += 1
            return _answer_response(
                json.dumps({"clarification": {"question": question}})
            )

        def plan(stream, state=None, *, credential=token):
            body = {
                **self.bodies["research", stream],
                "queries": [
                    {"table": table} for table in ("outputs", "notes", "inputs")
                ],
            }
            if state is not None:
                body["research_state"] = state
            return requests.post(
                client.url + "/agents/research",
                headers={"Authorization": f"Bearer {credential['encoded']}"},
                json=body,
                timeout=30,
            )

        previous_reply = self.generator.reply
        self.generator.reply = reply
        try:
            refusals = []
            if withdrawn is not None:
                # Re-submit the exact state the server previously resumed.
                # Authentication must fail before even starting an SSE stream.
                assert prior is not None and withdrawn["key_id"] != token["key_id"]
                for stream in (False, True):
                    response = plan(stream, prior, credential=withdrawn)
                    _assert_query_withheld(
                        response, (question, prior["signature"]), (401,)
                    )
                    assert calls == 0 and not self.generator.errors
                    refusals.append(response)

            if prior is not None:
                for stream in (False, True):
                    denied = plan(stream, prior)
                    assert calls == 0 and not self.generator.errors
                    if stream:
                        assert denied.status_code == 200, denied.text
                        assert "event: error" in denied.text
                        assert "InvalidResearchState" in denied.text
                        assert "event: done" not in denied.text
                    else:
                        assert denied.status_code == 400, denied.text
                        assert "research_state" in denied.text
                    assert question not in denied.text
                    assert prior["signature"] not in denied.text
                    assert '"research_state"' not in denied.text
                    refusals.append(denied)

            def accepted_plan(state, expected_calls):
                accepted = plan(False, state)
                assert accepted.status_code == 200, accepted.text
                assert calls == expected_calls and not self.generator.errors
                result = accepted.json()
                assert result["status"] == "clarification_required"
                assert result["questions"][0]["question"] == question
                state = result["research_state"]
                assert state["signature"] and state["phase"] == "plan"
                assert state["usage"]["llm_calls"] == expected_calls
                return state

            # Reuse the exact checkpoint that resumed successfully, with
            # retained usage distinguishing that resume from a fresh request.
            state = accepted_plan(None, 1)
            accepted_plan(state, 2)
            if withdrawn is not None:
                role = "primary" if client is self.api else "promoted"
                _record_revocation(self.request, f"{role}-research-resume", *refusals)
            return state
        finally:
            self.generator.reply = previous_reply

    def withdraw(self, cluster, ids):
        _as(self.api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        for call in self.bodies:
            self.withdraw_one(cluster, call, ids)
        self.check_revoked(self.api, ids)

    def withdraw_one(self, cluster, call, ids):
        changed = Future()
        agent, stream = call
        answer = self.answer
        if agent == "research":
            # The planner can return a signed, resumable state before any
            # hits are emitted. Confirm this exact request reaches that path.
            answer = json.dumps({"clarification": {"question": self.answer}})
            self.generator.reply = lambda _payload: _answer_response(answer)
            accepted = self.submit(self.api, call)
            assert accepted.status_code == 200, accepted.text
            assert self.answer in accepted.text and '"research_state"' in accepted.text
            if stream:
                assert "event: done" in accepted.text
            else:
                assert accepted.json()["status"] == "clarification_required"

        key_id = self.tokens[call]["key_id"]

        def reply(payload):
            try:
                response = self.api.request_raw(
                    "DELETE", f"{self.path}/{key_id}", timeout=60
                )
            except Exception as exc:
                changed.set_exception(exc)
            else:
                changed.set_result((json.dumps(payload), response))
            return _answer_response(answer)

        self.generator.reply = reply
        before = _primary_lsn(cluster)
        blocked = self.submit(self.api, call)
        assert changed.done(), (blocked.text, self.generator.errors)
        prompt, withdrawal = changed.result()
        assert not self.generator.errors, self.generator.errors
        assert self.answer not in blocked.text
        if agent == "research":
            assert "summarize the results" in prompt
            assert '"research_state"' not in blocked.text
            assert "event: done" not in blocked.text
        else:
            for identity in ids:
                assert "id=" + identity in prompt
        if stream and (agent == "retrieval" or blocked.status_code == 200):
            # The hit was authorized before the model call. Only the
            # terminal error may follow it once the key is withdrawn.
            _assert_revoked_stream(blocked, ids if agent == "retrieval" else ())
        else:
            _assert_query_withheld(blocked, ids, (401, 403))
        _confirm_answer_withdrawal(
            cluster, self.api, self.path, key_id, before, withdrawal
        )
        step = f"pending-{agent}" + ("-stream" if stream else "")
        _record_revocation(self.request, step, blocked)

    def check_revoked(self, client, ids):
        def unexpected(_payload):
            raise AssertionError("a withdrawn key reached the generator")

        self.generator.reply = unexpected
        retries = []
        for call in self.bodies:
            response = self.submit(client, call)
            _assert_query_withheld(response, (*ids, self.answer), (401,))
            retries.append(response)
        assert not self.generator.errors, self.generator.errors
        role = "primary" if client is self.api else "promoted"
        _record_revocation(self.request, f"{role}-retry", *retries)


def test_standby_promotion_preserves_context_vectors(
    check_retrieval,
    ha_cluster,
    monkeypatch,
    echo_generator,
    progressive_openai_embedder,
    inference_reranker_server,
    request,
):
    from conftest import InferenceEmbeddingServer
    from index_alias_qualification import swap

    providers = ExitStack()
    request.addfinalizer(providers.close)
    sparse_server = InferenceEmbeddingServer()
    providers.callback(sparse_server.stop)
    cluster = ha_cluster
    api = _setup_context_standby(cluster, monkeypatch, echo_generator)
    api.post(
        "/tables/outputs/indexes/brief_search",
        {"type": "full_text", "sources": [{"artifact": "brief", "field": "statement"}]},
    )
    artifacts = "/tables/outputs/artifacts"
    api.put(
        f"{artifacts}/chunks/enrichment",
        {
            "kind": "chunk",
            "field": "statement",
            "source_artifact_name": "brief",
            "chunk_size": 128,
            "chunk_overlap": 16,
            "chunker": {
                "provider": "antfly",
                "model": "fixed-bert-tokenizer",
                "store_chunks": True,
                "text": {"target_tokens": 64, "overlap_tokens": 8},
            },
        },
    )
    api.put(
        f"{artifacts}/dense/enrichment",
        {
            "kind": "embedding",
            "field": "text",
            "source_artifact_name": "chunks",
            "expected_dims": 3,
            "producer": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": progressive_openai_embedder.url,
            },
        },
    )
    api.post(
        "/tables/outputs/indexes/semantic",
        {"type": "embeddings", "sources": [{"artifact": "dense"}]},
    )
    api.put(
        f"{artifacts}/terms/enrichment",
        {
            "kind": "embedding",
            "field": "text",
            "source_artifact_name": "chunks",
            "producer": {
                "provider": "antfly",
                "model": "antfly-sparse-v1",
                "api_url": sparse_server.url,
            },
        },
    )
    api.post(
        "/tables/outputs/indexes/lexical",
        {"type": "embeddings", "sparse": True, "sources": [{"artifact": "terms"}]},
    )
    search = {
        "embeddings": {"semantic": [1.0, 0.0, 0.0]},
        "indexes": ["semantic"],
        "limit": 20,
    }
    # A nested similarity filter selects the physical index without naming
    # it at the top level. Its authorization must survive replay as well.
    predicate = {
        "index": "semantic",
        "vector": search["embeddings"]["semantic"],
        "max_distance": 2.0,
    }
    similar = {"query": {"bool": {"filter": [{"similar": predicate}]}}, "limit": 20}
    alias = {"embeddings": {"live": search["embeddings"]["semantic"]}, "limit": 20}
    sparse = {
        "embeddings": {"lexical": {"indices": [7, 42], "values": [1.0, 0.5]}},
        "indexes": ["lexical"],
        "limit": 20,
    }
    public = {
        "full_text_search": {"field": "body", "match": "seeded"},
        "fields": ["body"],
        "limit": 20,
    }
    reranker = {
        "provider": "antfly",
        "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
        "url": inference_reranker_server.url,
        "field": "body",
    }
    public_rank = {**public, "reranker": reranker, "profile": True}
    # Independently protect the provider input selector and the provenance
    # of ranked candidates, even with just a public field in the response.
    derived_rank = {
        "full_text_index": "brief_search",
        "full_text_search": {"field": "statement", "match": "protected"},
        "reranker": {**reranker, "field": "statement"},
        "profile": True,
        "limit": 20,
    }
    selector_rank = {
        **public_rank,
        "reranker": {**reranker, "field": "_artifacts.brief.statement"},
    }
    sparse_rank = {**public_rank, **sparse}
    highlighted = {**public, "highlight": {"fields": ["body"]}}
    hybrid = {**highlighted, **search}
    alias_rank = {**highlighted, **alias, "reranker": reranker, "profile": True}
    counts = [{**query, "count": True} for query in (search, sparse, alias)]
    hybrid_count = {**hybrid, "count": True}
    facets = {"owners": {"type": "terms", "field": "_parent_doc_key", "size": 10}}
    aggregated = [{**query, "aggregations": facets} for query in (search, sparse)]
    path = "/tables/outputs/query"

    def projection(client, key):
        return client.get(
            f"/tables/outputs/documents/{key}"
            "?fields=body,_chunks.chunks,_artifacts.dense,_artifacts.terms&artifact_view=seed"
        )

    def ready(client, keys, expected_ids=None, *, query=search):
        response = client.request_raw("POST", path, json=query)
        if response.status_code == 503:
            return False
        assert response.status_code == 200, response.text
        hits = response.json()["responses"][0]["hits"]["hits"]
        if expected_ids is not None:
            return sorted(hit["_id"] for hit in hits) == expected_ids
        return {
            hit.get("hierarchy", {}).get("parent_doc_key") or hit["_id"] for hit in hits
        } == set(keys)

    def publish(key, replicated):
        for table, row in (
            (
                "inputs",
                {"org": "permitted", "segment": key, "title": f"protected {key}"},
            ),
            ("outputs", {"source": key, "body": key}),
        ):
            response = api.request_raw(
                "POST",
                f"/tables/{table}/batch",
                json={
                    "inserts": {key: row},
                    "sync_level": "write" if table == "inputs" else "enrichments",
                },
                timeout=60,
            )
            if replicated:
                _wait_for_batch_durability(cluster, response)
            else:
                assert response.ok, response.text

    publish("seeded", False)
    assert _wait_until(lambda: ready(api, ["seeded"]))
    assert _wait_until(lambda: ready(api, ["seeded"], query=sparse))
    swap(api.s, api.url, "outputs", "semantic", "ha-semantic")
    assert ready(api, ["seeded"], query=alias)

    ranked_facets = {**sparse_rank, "aggregations": facets}

    def revoke_while_ranking(inherited, revoke_source):
        result = _revoke_during_rerank(
            api, inference_reranker_server, inherited, ranked_facets, revoke_source
        )
        assert result["aggregations"]["owners"]["buckets"], result

    # Keep two active keys for the same unrestricted owner. Only one
    # carries a source-row restriction in the portable auth seed.
    credentials = "/auth/v1/users/both_tables/api-keys"
    unrestricted = api.post(credentials, {"name": "vector-reader"})
    embedding_key = api.post(credentials, {"name": "pending-embedding"})
    summary_key = api.post(credentials, {"name": "pending-summary"})
    restricted = api.post(
        credentials,
        {
            "name": "scoped-vector-reader",
            "row_filter": {"inputs": {"term": {"org": "public"}}},
        },
    )

    def check_key_scope(client, documents, ids=None):
        def brief(key):
            return client.get(
                f"/tables/outputs/documents/{key}?fields=body,_artifacts.brief"
            )

        client.s.headers["Authorization"] = f"Bearer {unrestricted['encoded']}"
        assert ready(client, documents, ids, query=alias)
        assert _wait_until(
            lambda: all(
                "_artifacts" in projection(client, key)
                and "brief" in brief(key).get("_artifacts", {})
                for key in documents
            )
        )
        client.s.headers["Authorization"] = f"Bearer {restricted['encoded']}"
        for key in documents:
            assert projection(client, key) == {"body": key}
            assert brief(key) == {"body": key}
        blocked = client.request_raw("POST", path, json=alias)
        assert blocked.status_code == 403, blocked.text
        assert '"hits"' not in blocked.text and '"total"' not in blocked.text

    def check_highlight(hits):
        assert any(
            "seeded" in part["text"]
            for hit in hits
            for part in hit.get("_highlights", {}).get("body", [])
        ), hits

    # Keep this key and both table grants. Withdraw only the source row
    # of the admitted hybrid hit while the reranker is handling it.
    _create_user(api, "vector_rows", [("inputs", "read"), ("outputs", "read")])
    owner = "/auth/v1/users/vector_rows"
    reader = api.post(f"{owner}/api-keys", {"name": "hybrid"})
    source = "/tables/inputs/documents/seeded"
    output = "/tables/outputs/documents/seeded"
    dependency = output + "/artifacts/brief/dependencies"
    streamed_output = "/tables/outputs/documents/streamed"
    api.s.headers["Authorization"] = f"Bearer {reader['encoded']}"
    assert api.get(source)["segment"] == "seeded"
    assert _wait_until(lambda: "_artifacts" in projection(api, "seeded"))
    assert api.get(dependency)["versions"]
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    admitted = _revoke_during_rerank(
        api,
        inference_reranker_server,
        reader,
        alias_rank,
        lambda: api.put(
            f"{owner}/row-filters/inputs", {"term": {"segment": "streamed"}}
        ),
    )

    def check_alias_rank(result):
        hits = result["hits"]["hits"]
        assert any("semantic" in hit.get("_index_scores", {}) for hit in hits), hits
        check_highlight(hits)

    check_alias_rank(admitted)

    def check_source_row(client):
        client.s.headers["Authorization"] = f"Bearer {reader['encoded']}"
        # The streamed row and a public highlighted match must still work.
        assert client.get("/tables/inputs/documents/streamed")["segment"] == "streamed"
        hidden = client.request_raw("GET", source)
        assert hidden.status_code == 404 and "protected" not in hidden.text
        report = client.request_raw("GET", dependency)
        assert report.status_code == 404 and "versions" not in report.text
        assert projection(client, "seeded") == {"body": "seeded"}
        assert client.get(output + "?fields=body,_artifacts.brief") == {
            "body": "seeded"
        }
        # The same bearer can prove the streamed brief's input row. Its
        # downstream chunks and vectors lack their own row commitments.
        point = client.request_raw(
            "GET",
            streamed_output
            + "?fields=body,_artifacts.brief,_chunks.chunks,_artifacts.dense,_artifacts.terms",
        )
        assert point.status_code == 200 and point.json() == streamed_brief
        assert projection(client, "streamed") == {"body": "streamed"}
        lineage = client.request_raw(
            "GET", streamed_output + "/artifacts/brief/dependencies"
        )
        assert lineage.status_code == 200 and lineage.json()["versions"]
        assert "row_digest" not in lineage.text and "evidence_ref" not in lineage.text
        visible = client.post(path, highlighted)["responses"][0]["hits"]["hits"]
        check_highlight(visible)
        assert "protected" not in json.dumps(visible)
        before = inference_reranker_server.requests_received
        blocked = client.request_raw("POST", path, json=alias_rank)
        _assert_query_withheld(
            blocked, ("protected", "seeded", "streamed", *expected_ids)
        )
        assert inference_reranker_server.requests_received == before
        role = "primary" if client is api else "promoted"
        _record_revocation(request, f"{role}-vector-row", hidden, report, blocked)
        _record_revocation(request, f"{role}-vector-point", point, lineage)

    check_key_scope(api, ("seeded",))
    pending = _PendingAnswers(request, api, buffered=alias, streaming=sparse)
    identity, check_revoked = _seed_context_standby(
        cluster, monkeypatch, api, projection, revoke_during=revoke_while_ranking
    )
    publish("streamed", True)
    keys = ("seeded", "streamed")
    assert _wait_until(lambda: ready(api, keys) and ready(api, keys, query=sparse))
    expected = {key: projection(api, key) for key in keys}
    streamed_brief = api.get(streamed_output + "?fields=body,_artifacts.brief")
    assert set(streamed_brief) == {"body", "_artifacts"}
    assert set(streamed_brief["_artifacts"]) == {"brief"}
    assert "protected streamed" in json.dumps(streamed_brief["_artifacts"]["brief"])
    expected_ids = []
    for key, row in expected.items():
        chunks = row["_chunks"]["chunks"]
        vectors = row["_artifacts"]["dense"]["value"]
        assert f"protected {key}" in json.dumps(chunks)
        assert {vector["chunk_id"] for vector in vectors} == {
            chunk["_chunk_id"] for chunk in chunks
        }
        terms = row["_artifacts"]["terms"]["value"]
        assert sorted(term["chunk_id"] for term in terms) == sorted(
            chunk["_chunk_id"] for chunk in chunks
        )
        for term in terms:
            assert term["indices"] == [7, 42] and len(term["values"]) == 2
        encoded = base64.urlsafe_b64encode(key.encode()).rstrip(b"=").decode()
        name = base64.urlsafe_b64encode(b"chunks").rstrip(b"=").decode()
        for vector in vectors:
            assert len(vector["vector"]) == 3
            expected_ids.append(f"af1:chunk:{encoded}:{name}:{vector['chunk_id']}")
    expected_ids.sort()
    assert _wait_until(lambda: ready(api, keys, expected_ids, query=sparse))
    # The key was active in the seed. Its withdrawal during a query embedding
    # must reach the standby before lossless promotion. The sibling key stays
    # valid for the same chunk index after both providers are offline.
    before = _primary_lsn(cluster)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    _, blocked, retry = _withdraw_embedding_key(
        api,
        progressive_openai_embedder,
        inference_reranker_server,
        path,
        {**public_rank, "indexes": ["semantic"], "aggregations": facets},
        "both_tables",
        embedding_key,
        (
            "protected",
            "seeded",
            "streamed",
            '"aggregations"',
            '"profile"',
            *expected_ids,
        ),
    )
    after = _primary_lsn(cluster)
    assert after > before
    _wait_for_standby_applied(cluster, after)
    _record_revocation(request, "embedding-key", blocked, retry)
    # This key was valid at capture. Let the primary compact the exact
    # protected chunk IDs, then withdraw the key before the summarizer
    # returns. The destination generator must never receive that summary.
    summary_query = {"table": "outputs", **alias}

    def check_summary(client, token, **kwargs):
        return _check_compacted_answer(
            client, pending.generator, token, summary_query, expected_ids, **kwargs
        )

    def withdraw_summary_key():
        response = api.request_raw(
            "DELETE", f"{credentials}/{summary_key['key_id']}", timeout=60
        )
        assert response.status_code == 204, response.status_code

    check_summary(api, summary_key)
    before = _primary_lsn(cluster)
    summary = check_summary(api, summary_key, stream=True, revoke=withdraw_summary_key)
    after = _primary_lsn(cluster)
    assert after > before
    _wait_for_standby_applied(cluster, after)
    primary_retry = check_summary(api, summary_key, denied=401)

    providers.close()
    echo_generator.stop()
    progressive_openai_embedder.stop()

    def assert_reranked(client, query):
        before = inference_reranker_server.requests_received
        response = client.post(path, query)["responses"][0]
        assert response["profile"]["reranker"]["documents_reranked"] > 0, response
        assert inference_reranker_server.requests_received > before
        return response

    def verify(client):
        _as(client, "admin", AUTH_BOOTSTRAP_PASSWORD)
        # The local chunk projection can finish after the vector index on promotion.
        assert _wait_until(
            lambda: (
                all(
                    ready(client, keys, expected_ids, query=query)
                    for query in (search, sparse, alias)
                )
                and all(projection(client, key) == expected[key] for key in keys)
            )
        )
        _as(client, "both_tables", "both_tables")
        for query in (search, sparse, alias):
            assert ready(client, keys, expected_ids, query=query)
        for query in (alias, sparse):
            check_retrieval(client, query, expected_ids, allowed=True)
        check_alias_rank(assert_reranked(client, alias_rank))
        for query in (derived_rank, sparse_rank, ranked_facets):
            assert_reranked(client, query)
        for query in aggregated:
            result = client.post(path, query)["responses"][0]
            buckets = result["aggregations"]["owners"]["buckets"]
            assert {bucket["key"]: bucket["doc_count"] for bucket in buckets} == {
                key: len(expected[key]["_chunks"]["chunks"]) for key in keys
            }, result
        combined = client.post(path, hybrid)["responses"][0]["hits"]
        hits = combined["hits"]
        assert any("semantic" in hit["_index_scores"] for hit in hits), hits
        check_highlight(hits)
        for query in counts:
            counted = client.post(path, query)["responses"][0]["hits"]
            assert counted["hits"] == []
            assert counted["total"] == {"relation": "exact", "value": len(expected_ids)}
        counted = client.post(path, hybrid_count)["responses"][0]["hits"]
        assert counted["hits"] == []
        if counted["total"]["relation"] == "gte":
            assert 0 < counted["total"]["value"] <= combined["total"]["value"]
        else:
            assert counted["total"] == combined["total"]
        membership = client.post(path, similar)["responses"][0]
        assert membership["status"] == 200, membership
        for key in keys:
            assert projection(client, key) == expected[key]
        # Repeat after replay and promotion. Admission of the sibling
        # key cannot authorize derived data or calls to a model provider.
        check_key_scope(client, keys, expected_ids)
        denied(client)
        check_source_row(client)
        client.s.headers["Authorization"] = f"Bearer {embedding_key['encoded']}"
        blocked = client.request_raw("POST", path, json=alias)
        assert blocked.status_code == 401, blocked.text
        assert '"hits"' not in blocked.text
        assert all(identity not in blocked.text for identity in expected_ids)
        client.s.headers["Authorization"] = f"Bearer {unrestricted['encoded']}"
        assert ready(client, keys, expected_ids, query=alias)
        assert ready(client, keys, expected_ids, query=sparse)
        for user in ("filtered", "owner_only"):
            _as(client, user, user)
            denied(client)

    def denied(client):
        for key in keys:
            assert projection(client, key) == {"body": key}
        for query in (alias, sparse):
            check_retrieval(client, query, expected_ids, allowed=False)
        # A public text match stays readable, but adding restricted chunk
        # candidates must deny the whole ranking, its counts and its buckets.
        visible = client.post(path, public)["responses"][0]["hits"]["hits"]
        assert [hit["_id"] for hit in visible] == ["seeded"]
        assert "protected" not in json.dumps(visible)
        assert_reranked(client, public_rank)
        before = inference_reranker_server.requests_received
        for query in (
            selector_rank,
            derived_rank,
            sparse_rank,
            ranked_facets,
            search,
            *counts,
            similar,
            alias,
            sparse,
            *aggregated,
            hybrid,
            hybrid_count,
        ):
            response = client.request_raw("POST", path, json=query)
            assert response.status_code == 403, response.text
            for marker in (
                '"hits"',
                '"aggregations"',
                '"buckets"',
                '"_highlights"',
                "protected seeded",
                "protected streamed",
            ):
                assert marker not in response.text
        assert inference_reranker_server.requests_received == before

    verify(api)
    pending.withdraw(cluster, expected_ids)
    check_revoked(api, denied)
    lsn = _primary_lsn(cluster)
    _wait_for_standby_applied(cluster, lsn)
    promoted, _ = _promote_context_standby(cluster, lsn, identity)
    _check_promoted_source_revocation(promoted, verify, denied, check_revoked)
    pending.check_revoked(promoted, expected_ids)
    # The promoted receiver must enforce the streamed key withdrawal
    # and the independently scoped key from the seed, while still serving
    # the unrestricted sibling after the indexing providers are offline.
    promoted_retry = check_summary(promoted, summary_key, denied=401)
    check_summary(promoted, restricted, denied=403)
    check_summary(promoted, unrestricted, stream=True)
    _record_revocation(request, "summary-key", summary, primary_retry, promoted_retry)


def test_standby_promotion_preserves_statement_grants(
    request, ha_cluster, monkeypatch, echo_generator
):
    """A SQL selector and the different table it hydrates both gate replay."""
    _check_standby_statement_grants(
        request, ha_cluster, monkeypatch, echo_generator, cypher=False
    )


def test_standby_promotion_preserves_cypher_statement_grants(
    request, ha_cluster, monkeypatch, echo_generator
):
    """A revoked graph grant with both tables readable still fences the index."""
    _check_standby_statement_grants(
        request, ha_cluster, monkeypatch, echo_generator, cypher=True
    )


def _check_statement_index(client, documents, *, allowed, downstream=False):
    from test_context_sources_auth import _artifact_identity, _setup_unavailable

    if downstream:
        table, index, artifact = "reports", "digest_search", "digest"
    else:
        table, index, artifact = "outputs", "lookup", "brief"
    path = f"/tables/{table}/query"
    search = {
        "full_text_index": index,
        "full_text_search": {"field": "statement", "match": "protected"},
        "highlight": {"fields": ["statement"]},
        "limit": 8,
    }
    count = {**search, "count": True, "limit": 0}
    expected = {f"af1:asset:{_artifact_identity(key, artifact)}" for key in documents}
    if not allowed:
        denied = []
        for query in (search, count):
            response = client.request_raw("POST", path, json=query)
            _assert_query_withheld(response, ("protected", "af1:asset:", *expected))
            denied.append(response)
        return denied

    def ready():
        response = client.request_raw("POST", path, json=search)
        if _setup_unavailable(response):
            return None
        assert response.status_code == 200, response.status_code
        hits = response.json()["responses"][0]["hits"]["hits"]
        if len(hits) < len(expected):
            return None
        assert len(hits) == len(expected)
        assert {hit["_id"] for hit in hits} == expected
        for hit in hits:
            assert any(
                "protected" in part["text"].lower()
                for part in hit["_highlights"]["statement"]
            )
        return response

    found = _wait_until(ready)
    assert found is not None, (table, index, documents)
    counted = client.request_raw("POST", path, json=count)
    assert counted.status_code == 200, counted.status_code
    hits = counted.json()["responses"][0]["hits"]
    assert hits["hits"] == []
    assert hits["total"] == {"relation": "exact", "value": len(expected)}
    return found, counted


def _standby_projection(client, case, credential, *, revoked=False):
    """Read every seeded and streamed key through the supported HA projection."""
    relational = case.mode == "relational"
    path = "rows/query" if relational else "documents"
    response = requests.post(
        f"{client.url}/tables/{case.table}/{path}",
        json={"fields": ["body"], "limit": len(case.rows) + 2},
        headers={"Authorization": f"Bearer {credential['encoded']}"},
        timeout=30,
    )
    if revoked:
        assert "X-Antfly-Version" not in response.headers
        _assert_query_withheld(
            response,
            (
                '"_id"',
                '"row"',
                '"body"',
                '"version"',
                '"later"',
                *case.rows,
                *(row["body"] for row in case.rows.values()),
                case.later["body"],
            ),
            (401,),
        )
        return response
    assert response.status_code == 200, (case.mode, response.status_code)
    actual = {}
    for line in response.text.splitlines():
        item = json.loads(line)
        key = item.pop("_id")
        assert key not in actual, "duplicate standby projection"
        actual[key] = item["row"] if relational else item
    case.assert_rows(actual, include_later=True)
    return response


def _standby_sql_guard(client, case, credential):
    # This POST can also carry mutations. HA rejects it before credential
    # dispatch, so a 503 here cannot prove key withdrawal.
    response = statements.fetch(client, case, credential)
    assert response.status_code == 503, (case.mode, response.status_code)
    assert response.json() == {
        "error": "mutation is not continuously replicated while HA is active",
        "code": "ha_mutation_not_replicated",
        "surface": "unclassified_non_get",
    }
    return response


def _check_standby_statement_grants(
    request, cluster, monkeypatch, echo_generator, *, cypher
):
    from test_context_sources import _statement_from_row
    from test_context_sources_auth import _statement_projection

    sources = ("reports",) if cypher else ("reports", "memberships")
    api = _start_context_primary(cluster, monkeypatch, sources=sources)
    selected = "org:member"
    title = "protected member title"
    rows = {selected: {"title": title}}
    if not cypher:
        rows["org:another"] = {"title": "not a member"}
    api.batch_write("inputs", {"inserts": rows, "sync_level": "full_index"})
    inputs = int(api.get("/tables/inputs")["table_id"])
    permissions = "/auth/v1/users/both_tables/permissions"
    extra_grants = []
    if cypher:
        resource, kind = "org_graph", "graph"
        api.post(
            f"/graphs/{resource}",
            {"labels": [{"name": "Org", "table": "inputs"}], "relationships": []},
        )
        graph = api.post(f"/graphs/{resource}/query", {"query": "RETURN 1"})
        statement = {"cypher": {"graph": resource, "query": "MATCH (o:Org) RETURN o"}}
        extra_grants.append((resource, "read", kind))
    else:
        resource, kind = "memberships", "table"
        api.batch_write(
            resource,
            {"inserts": {selected: {"active": True}}, "sync_level": "full_index"},
        )
        selector = int(api.get(f"/tables/{resource}")["table_id"])
        assert inputs != selector
        statement = {"sql": {"statement": "SELECT _id FROM memberships ORDER BY _id"}}
    permission = {"resource": resource, "resource_type": kind, "type": "read"}
    withdraw = f"?resource={resource}&resourceType={kind}"
    source = {"query": {"table": "inputs", **statement}, "fields": ["title"]}
    registered = api.put(
        "/tables/outputs/artifacts/brief/enrichment",
        _enrichment(echo_generator, {"orgs": source}),
    )
    language = "cypher" if cypher else "sql"
    assert registered["context_sources"]["orgs"]["reason"] == language
    if cypher:
        api.post(permissions, permission)
        api.post(
            "/tables/outputs/indexes/lookup",
            {
                "type": "full_text",
                "sources": [{"artifact": "brief", "field": "statement"}],
            },
        )
    # The report references only the published brief. Its grant on the
    # selector must survive both a base backup and a later journal replay.
    api.put(
        "/tables/reports/artifacts/digest/enrichment",
        _enrichment(
            echo_generator,
            {
                "brief": {
                    "document": {"table": "outputs", "key_from": "/note"},
                    "fields": ["_artifacts.brief"],
                    "required": True,
                }
            },
        ),
    )
    api.post(
        "/tables/reports/indexes/digest_search",
        {
            "type": "full_text",
            "sources": [{"artifact": "digest", "field": "statement"}],
        },
    )
    _create_user(
        api,
        "no_selector",
        [("outputs", "read"), ("inputs", "read"), ("reports", "read"), *extra_grants],
    )
    # Keep the SQL workload on the authenticated statement listener. Both
    # tables and their grants must exist before the standalone seed is cut.
    cases = () if cypher else statements.cases()
    for case in cases:
        # Seed creation runs outside HA. The standalone single-shard default
        # owns vectors separately, which neither standby role can replicate.
        definition = statements.definition(case)
        definition["storage"] = {"dense_embeddings": "primary_lsm"}
        api.create_table(case.table, definition)
        storage = api.get(f"/tables/{case.table}")["storage"]
        assert storage["dense_embeddings"] == "primary_lsm", case.mode
        api.batch_write(case.table, {"inserts": case.rows, "sync_level": "full_index"})
        api.post(permissions, statements.grant(case))
    keys = "/auth/v1/users/both_tables/api-keys"
    reader = api.post(keys, {"name": "regranted"})
    retired = api.post(keys, {"name": "withdraw-after-stream"})
    for case in cases:
        before = statements.allowed(case, statements.fetch(api, case, reader))
        statements.withdraw(api, permissions, case)
        blocked = statements.denied(case, statements.fetch(api, case, reader), 403)
        api.post(permissions, statements.grant(case))
        restored = statements.allowed(case, statements.fetch(api, case, reader))
        _record_revocation(request, f"seed-sql-{case.mode}", before, blocked, restored)
    retained = {}
    digests = {}

    def projection(client, key):
        return client.get(f"/tables/outputs/documents/{key}?fields=body,_artifacts")

    def check_digest(client, key, marker):
        path = f"/tables/reports/documents/{key}"
        row = client.get(path + "?fields=body,_artifacts")
        assert row["body"] == f"report {key}"
        response = client.request_raw("GET", path + "/artifacts/digest/dependencies")
        if marker is None:
            assert row == {"body": f"report {key}"}
            assert response.status_code == 403, response.status_code
            for value in ("versions", "statement:v1:", title):
                assert value not in response.text
            return
        assert response.status_code == 200, response.status_code
        assert title in (_statement_from_row(row, "digest") or "")
        current = response.json()["versions"][0]
        inherited = current["inherited_source_table_ids"]
        assert [item for item in inherited if item.startswith("statement:v1:")] == [
            marker
        ]
        assert "inherited_rows" not in current
        if key in digests:
            assert current == digests[key], key
        else:
            digests[key] = current

    def check(client, key, *, allowed):
        row = projection(client, key)
        response = client.request_raw(
            "GET", f"/tables/outputs/documents/{key}/artifacts/brief/dependencies"
        )
        if not allowed:
            assert row == {"body": key}
            assert response.status_code == 403, response.status_code
            for value in ("versions", "statement:v1:", title):
                assert value not in response.text
            check_digest(client, key, None)
            return response
        assert response.status_code == 200, response.status_code
        value = _statement_from_row(row, "brief")
        assert isinstance(value, str), key
        assert row["body"] == value.partition("\n")[0] == key
        assert _statement_projection(value, selected) == {"title": title}
        report = response.json()
        current = report["versions"][0]
        fresh = report["freshness"]
        assert current["version"] == fresh["version"] > 0
        assert current["generation"] == fresh["published_generation"] > 0
        assert current["input_fingerprint"] == fresh["input_fingerprint"]
        assert current["output_digest"].startswith("sha256:")
        hydrated, marker = sorted(current["inherited_source_table_ids"])
        assert hydrated == f"srv:{inputs}"
        assert "inherited_rows" not in current
        assert marker.startswith("statement:v1:")
        encoded = marker.removeprefix("statement:v1:")
        frame = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
        assert base64.urlsafe_b64encode(frame).rstrip(b"=").decode() == encoded
        if cypher:
            assert frame[:25] == struct.pack(
                ">QBQQ",
                inputs,
                2,
                int(graph["graph_incarnation"]),
                int(graph["graph_revision"]),
            )
            assert any(frame[25:57]), "missing graph binding digest"
            assert frame[57:] == struct.pack(">BQ", 1, inputs) + resource.encode()
            if "seeded" in retained:
                assert marker in retained["seeded"]["inherited_source_table_ids"]
        else:
            assert frame == struct.pack(">QBQ", inputs, 1, selector)
        if key in retained:
            assert current == retained[key], key
        check_digest(client, key, marker)
        return response

    def write(table, key, row, *, replicated):
        batch = {"inserts": {key: row}, "sync_level": "enrichments"}
        if replicated:
            before = _primary_lsn(cluster)
            result = api.request_raw(
                "POST", f"/tables/{table}/batch", json=batch, timeout=60
            )
            lsn, _ = _wait_for_batch_durability(cluster, result)
            assert lsn > before
        else:
            api.batch_write(table, batch)

    def publish(key, *, replicated):
        write("outputs", key, {"body": key}, replicated=replicated)
        assert _wait_until(
            lambda: title in (_statement(api, "outputs", key, "brief") or "")
        )
        assert echo_generator.calls_for(key) > 0 and not echo_generator.errors
        body = f"report {key}"
        write("reports", key, {"body": body, "note": key}, replicated=replicated)
        assert _wait_until(
            lambda: title in (_statement(api, "reports", key, "digest") or "")
        )
        assert echo_generator.calls_for(body) > 0 and not echo_generator.errors
        retained[key] = check(api, key, allowed=True).json()["versions"][0]

    def use(client, credential):
        client.s.headers["Authorization"] = f"Bearer {credential['encoded']}"

    # HA rejects unreplicated permission edits. Exercise the same warmed
    # bearer across a selector-only withdrawal and regrant before capture.
    publish("seeded", replicated=False)
    use(api, reader)
    initial = check(api, "seeded", allowed=True)
    _check_statement_index(api, ("seeded",), allowed=True, downstream=True)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    removed = api.request_raw("DELETE", permissions + withdraw)
    assert removed.status_code == 204
    use(api, reader)
    denied = check(api, "seeded", allowed=False)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.post(permissions, permission)
    use(api, reader)
    restored = check(api, "seeded", allowed=True)
    step = "graph-regrant" if cypher else "selector-regrant"
    _record_revocation(request, step, initial, denied, restored)
    if cypher:
        # Persist a second reader's graph-only withdrawal in the seed.
        _as(api, "no_selector", "no_selector")
        admitted = check(api, "seeded", allowed=True)
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        api.delete("/auth/v1/users/no_selector/permissions" + withdraw)
        _as(api, "no_selector", "no_selector")
        withheld = check(api, "seeded", allowed=False)
        _record_revocation(request, "graph-withdrawal", admitted, withheld)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    identity, check_revoked = _seed_context_standby(
        cluster,
        monkeypatch,
        api,
        projection,
        sources=sources,
        extra_grants=extra_grants,
    )
    publish("streamed", replicated=True)
    pages = {}
    authorized_pages = {}
    for case in cases:
        responses = []
        with statements.bearer_reader(api, reader) as listener:
            authorized_pages[case.mode] = statements.StandbyPage.capture(listener, case)
        with statements.bearer_reader(api, retired) as listener:
            page = statements.StandbyPage.capture(listener, case, responses=responses)
            write(case.table, "later", case.later, replicated=True)
            page.resume(listener, responses=responses)
            pages[case.mode] = page
        _record_revocation(request, f"streamed-retained-{case.mode}", *responses)
        live = _standby_projection(api, case, retired)
        _record_revocation(request, f"streamed-{case.mode}-projection", live)
    echo_generator.stop()
    # Order the credential withdrawal after the streamed publication and
    # wait for its replay before restarting the receiver with no generator.
    use(api, retired)
    check(api, "streamed", allowed=True)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    before = _primary_lsn(cluster)
    response = api.request_raw("DELETE", f"{keys}/{retired['key_id']}", timeout=60)
    _confirm_answer_withdrawal(cluster, api, keys, retired["key_id"], before, response)
    lsn = _primary_lsn(cluster)
    documents = ("seeded", "streamed")
    promoted_pages = {}

    def no_access(client):
        return [check(client, key, allowed=False) for key in documents]

    def verify(client, *, role="promoted"):
        for case in cases:
            observed, fresh = pages[case.mode].assert_withdrawn(client, retired, reader)
            _record_revocation(request, f"{role}-retained-{case.mode}", *observed)
            authorized = []
            # A 401 for the withdrawn bearer alone cannot prove whether
            # replay preserved the original cut or promotion fenced it.
            original = authorized_pages[case.mode]
            with statements.bearer_reader(client, reader) as listener:
                if role == "primary":
                    original.resume(listener, responses=authorized)
                elif role == "promoted":
                    original.assert_fenced(listener, case, responses=authorized)
                else:
                    assert role == "cold-promoted"
                    original.assert_promoted_unavailable(
                        listener, case, responses=authorized
                    )
            if role == "promoted":
                assert case.mode not in promoted_pages
                promoted_pages[case.mode] = fresh
            _record_revocation(
                request, f"{role}-authorized-page-{case.mode}", *authorized
            )
            current = _standby_projection(client, case, reader)
            rejected = _standby_projection(client, case, retired, revoked=True)
            _record_revocation(
                request, f"{role}-{case.mode}-projection", current, rejected
            )
            _record_revocation(
                request,
                f"{role}-sql-guard-{case.mode}",
                _standby_sql_guard(client, case, reader),
                _standby_sql_guard(client, case, retired),
            )
        use(client, reader)
        reports = [check(client, key, allowed=True) for key in documents]
        results = _check_statement_index(
            client, documents, allowed=True, downstream=True
        )
        if cypher:
            hits = _check_statement_index(client, documents, allowed=True)
        _as(client, "no_selector", "no_selector")
        refused = no_access(client)
        withheld = _check_statement_index(
            client, documents, allowed=False, downstream=True
        )
        _record_revocation(request, f"{role}-digest-index", *results, *withheld)
        if cypher:
            assert client.get(f"/tables/inputs/documents/{selected}")["title"] == title
            denied = _check_statement_index(client, documents, allowed=False)
            _record_revocation(request, f"{role}-cypher-index", *hits, *denied)
        use(client, retired)
        rejected = client.request_raw(
            "GET", "/tables/outputs/documents/streamed?fields=body,_artifacts"
        )
        assert rejected.status_code == 401, rejected.status_code
        assert title not in rejected.text and '"body"' not in rejected.text
        step = "cypher" if cypher else "statement"
        _record_revocation(request, f"{role}-{step}", *reports, *refused, rejected)

    verify(api, role="primary")
    check_revoked(api, no_access)
    promoted, receipt = _promote_context_standby(cluster, lsn, identity)
    _check_promoted_source_revocation(promoted, verify, no_access, check_revoked)
    if cases:
        assert promoted_pages.keys() == set(statements.MODES)
        recovered = _restart_promoted_statement_writer(
            cluster, receipt, identity, monkeypatch
        )
        for case in cases:
            observed = promoted_pages[case.mode].assert_reopened(
                recovered, case, retired, reader
            )
            _record_revocation(request, f"cold-promoted-resume-{case.mode}", *observed)
        verify(recovered, role="cold-promoted")
        check_revoked(recovered, no_access)


def test_standby_promotion_preserves_ranked_graph_grants(
    check_retrieval,
    request,
    ha_cluster,
    monkeypatch,
    echo_generator,
    inference_reranker_server,
):
    """Both the ranked corpus and the graph behind its hits survive promotion."""
    from index_alias_qualification import swap
    from test_context_sources_auth import (
        _artifact_identity,
        _ranked_graph_source,
        _check_ranked_graph_impact,
        _check_ranked_graph_path,
    )

    cluster = ha_cluster
    sources = ("notes",)
    api = _start_context_primary(cluster, monkeypatch, sources=sources)
    ranking = _ranked_graph_source(api, echo_generator)
    api.put(
        "/tables/outputs/artifacts/brief/enrichment",
        _enrichment(echo_generator, {"reference": ranking}),
    )
    api.post(
        "/tables/outputs/indexes/lookup",
        {
            "type": "full_text",
            "sources": [{"artifact": "brief", "field": "statement"}],
        },
    )

    def batch(key):
        return {"inserts": {key: {"body": key}}, "sync_level": "enrichments"}

    api.batch_write("outputs", batch("seeded"))

    def projection(client, key):
        return client.get(f"/tables/outputs/documents/{key}?fields=body,_artifacts")

    def published(key):
        return "protected moon reference" in (
            _statement(api, "outputs", key, "brief") or ""
        )

    assert _wait_until(lambda: published("seeded"), timeout=30)
    swap(api.s, api.url, "outputs", "lookup", "ranked-brief")
    # Warm a bearer token before removing only its access to the ranking table.
    _create_user(
        api, "lost_notes", [(t, "read") for t in ("inputs", "notes", "outputs")]
    )
    token = api.post("/auth/v1/users/lost_notes/api-keys", {"name": "reader"})

    def bearer(client):
        client.s.headers["Authorization"] = f"Bearer {token['encoded']}"

    bearer(api)
    assert published("seeded")
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)

    def revoke_notes():
        removed = api.request_raw(
            "DELETE",
            "/auth/v1/users/lost_notes/permissions?resource=notes&resourceType=table",
        )
        assert removed.status_code == 204, removed.text

    ranked_alias = {
        "full_text_index": "live",
        "full_text_search": {"field": "statement", "match": "moon"},
        "highlight": {"fields": ["statement"]},
        "reranker": {
            "provider": "antfly",
            "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
            "url": inference_reranker_server.url,
            "field": "statement",
        },
        "profile": True,
        "limit": 10,
    }
    # Delete only the key during reranking. Its owner keeps the same grants
    # for the positive control on the seeded and promoted servers.
    credentials = "/auth/v1/users/both_tables/api-keys"
    withdrawn = api.post(credentials, {"name": "pending-rerank"})
    _revoke_during_rerank(
        api,
        inference_reranker_server,
        withdrawn,
        ranked_alias,
        lambda: api.delete(f"{credentials}/{withdrawn['key_id']}"),
        delete_key=True,
    )
    admitted = _revoke_during_rerank(
        api, inference_reranker_server, token, ranked_alias, revoke_notes
    )
    assert admitted["hits"]["hits"][0]["_highlights"]["statement"]
    # Keep every table grant, but withdraw the middle hop while the model
    # handles a previously admitted hit. Reuse this key after promotion.
    row_policy = "/auth/v1/users/filtered/row-filters/inputs"
    api.delete(row_policy)
    filtered_key = api.post("/auth/v1/users/filtered/api-keys", {"name": "walker"})

    def restrict_walk():
        api.put(row_policy, {"term": {"org": "permitted"}})

    _revoke_during_rerank(
        api, inference_reranker_server, filtered_key, ranked_alias, restrict_walk
    )
    # A role edit changes neither the API key nor the account's own grants.
    # It must still cancel an admitted rerank and survive the HA seed.
    role = "role:indirect-walker"
    role_policy = f"/auth/v1/subjects/{role}/row-filters/inputs"
    walker = "/auth/v1/users/indirect_walker"
    _create_user(
        api, "indirect_walker", [(t, "read") for t in ("inputs", "notes", "outputs")]
    )
    api.post(f"{walker}/roles", {"role": role})
    inherited_key = api.post(f"{walker}/api-keys", {"name": "inherited"})
    answer_query = {
        "full_text_index": "live",
        "full_text_search": {"field": "statement", "match": "moon"},
        "fields": ["body"],
        "limit": 10,
    }
    pending = _PendingAnswers(
        request, api, buffered=answer_query, streaming=answer_query, research=True
    )
    research = pending.check_research_resume(api, inherited_key)
    _revoke_during_rerank(
        api,
        inference_reranker_server,
        inherited_key,
        ranked_alias,
        lambda: api.put(role_policy, {"term": {"org": "permitted"}}),
    )
    assert api.get(f"{walker}/row-filters") == []
    # Check on the issuing process before a restart can independently
    # invalidate a plan. The inherited filter is the sole grant change.
    pending.check_research_resume(api, inherited_key, prior=research)
    streamed_key = api.post(credentials, {"name": "withdraw-after-seed"})
    interrupted_key = api.post(credentials, {"name": "withdraw-without-receiver"})
    sibling = api.post(credentials, {"name": "research-same-account"})
    identity, check_revoked = _seed_context_standby(
        cluster, monkeypatch, api, projection, sources=sources
    )
    result = api.request_raw(
        "POST", "/tables/outputs/batch", json=batch("streamed"), timeout=60
    )
    _wait_for_batch_durability(cluster, result)
    assert _wait_until(lambda: published("streamed"), timeout=30)
    keys = ("seeded", "streamed")
    expected = {key: projection(api, key) for key in keys}
    tables = sorted(
        f"srv:{api.get('/tables/' + name)['table_id']}" for name in ("inputs", "notes")
    )
    echo_generator.stop()

    answer_ids = ["af1:asset:" + _artifact_identity(key, "brief") for key in keys]

    def check(client, *, status):
        for key in keys:
            report = client.request_raw(
                "GET", f"/tables/outputs/documents/{key}/artifacts/brief/dependencies"
            )
            assert report.status_code == status, report.text
            if status == 200:
                assert (
                    report.json()["versions"][-1]["inherited_source_table_ids"]
                    == tables
                )
                assert projection(client, key) == expected[key]
            else:
                assert "versions" not in report.text and "moon" not in report.text
                assert projection(client, key) == {"body": key}
        before = inference_reranker_server.requests_received
        ranked = client.request_raw("POST", "/tables/outputs/query", json=ranked_alias)
        if status == 200:
            assert ranked.status_code == 200, ranked.text
            result = ranked.json()["responses"][0]
            assert result["profile"]["reranker"]["documents_reranked"] == len(keys)
            assert inference_reranker_server.requests_received > before
        else:
            assert ranked.status_code == 403, ranked.text
            assert inference_reranker_server.requests_received == before
            for marker in ("moon", '"_highlights"', '"profile"', '"total"', '"hits"'):
                assert marker not in ranked.text, ranked.text
        check_retrieval(client, answer_query, answer_ids, allowed=status == 200)
        for index in ("lookup", "live"):
            for count in (False, True):
                query = {
                    "full_text_index": index,
                    "full_text_search": {"field": "statement", "match": "moon"},
                    "highlight": {"fields": ["statement"]},
                    "count": count,
                    "limit": 0 if count else 10,
                }
                response = client.request_raw(
                    "POST", "/tables/outputs/query", json=query
                )
                if status != 200:
                    assert response.status_code == 403, response.text
                    assert all(
                        k not in response.text
                        for k in ("moon", "_highlights", '"total"', '"hits"')
                    )
                    continue
                assert response.status_code == 200, response.text
                hits = response.json()["responses"][0]["hits"]
                if count:
                    assert hits["total"]["value"] == len(keys)
                    assert not hits.get("hits")
                else:
                    assert {hit["_id"] for hit in hits["hits"]} == {
                        "af1:asset:" + _artifact_identity(key, "brief") for key in keys
                    }
                    for hit in hits["hits"]:
                        assert any(
                            "moon" in fragment["text"].lower()
                            for fragment in hit["_highlights"]["statement"]
                        )

    def denied(client, *, revoked="inputs"):
        check(client, status=403)
        _check_ranked_graph_impact(client, "outputs", keys, revoked=revoked)

    def check_filtered(client):
        _check_ranked_graph_path(client, middle=False)
        check(client, status=404)

    def reject_unreplicated_deletion(client):
        # This key survived the seed with a restricted graph walk. A failed
        # deletion must neither invalidate it locally nor relax the filter.
        _as(client, "admin", AUTH_BOOTSTRAP_PASSWORD)
        response = client.request_raw(
            "DELETE", f"/auth/v1/users/filtered/api-keys/{filtered_key['key_id']}"
        )
        assert response.status_code == 503, response.text
        assert response.json()["code"] == "ha_mutation_not_replicated"
        assert response.json()["surface"] == "auth_api_key"
        client.s.headers["Authorization"] = f"Bearer {filtered_key['encoded']}"
        check_filtered(client)

    def verify(client):
        _as(client, "both_tables", "both_tables")
        check(client, status=200)
        _check_ranked_graph_impact(client, "outputs", keys)
        client.s.headers["Authorization"] = f"Bearer {withdrawn['encoded']}"
        before = inference_reranker_server.requests_received
        rejected = client.request_raw(
            "POST", "/tables/outputs/query", json=ranked_alias
        )
        assert rejected.status_code == 401, rejected.text
        assert inference_reranker_server.requests_received == before
        for marker in (
            "moon",
            "seeded",
            "streamed",
            '"hits"',
            '"profile"',
            '"_highlights"',
        ):
            assert marker not in rejected.text
        _as(client, "filtered", "filtered")
        check_filtered(client)
        client.s.headers["Authorization"] = f"Bearer {filtered_key['encoded']}"
        check_filtered(client)
        _as(client, "indirect_walker", "indirect_walker")
        check_filtered(client)
        client.s.headers["Authorization"] = f"Bearer {inherited_key['encoded']}"
        check_filtered(client)
        _check_ranked_graph_impact(client, "outputs", keys, revoked="middle")
        bearer(client)
        _check_ranked_graph_path(client, middle=True)
        denied(client, revoked="notes")

    def withdrawn_ranked_read(client, token):
        client.s.headers["Authorization"] = f"Bearer {token['encoded']}"
        before = inference_reranker_server.requests_received
        rejected = client.request_raw(
            "POST", "/tables/outputs/query", json=ranked_alias
        )
        _assert_query_withheld(rejected, ("moon", *keys, *answer_ids), (401,))
        assert inference_reranker_server.requests_received == before
        return rejected

    def check_streamed_withdrawal(client):
        rejected = withdrawn_ranked_read(client, streamed_key)
        role = "primary" if client is api else "promoted"
        _record_revocation(request, f"{role}-ranked-key", rejected)

    verify(api)
    api.s.headers["Authorization"] = f"Bearer {streamed_key['encoded']}"
    check(api, status=200)
    # Issue and successfully resume on the live primary after seed capture.
    # This avoids a restart invalidating the checkpoint before withdrawal.
    streamed_plan = pending.check_research_resume(api, streamed_key)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    refused = api.request_raw("POST", credentials, json={"name": "unreplicated"})
    assert refused.status_code == 503, refused.text
    assert refused.json()["code"] == "ha_mutation_not_replicated"
    before_lsn = _primary_lsn(cluster)

    def withdraw_streamed_key():
        response = api.request_raw(
            "DELETE", f"{credentials}/{streamed_key['key_id']}", timeout=60
        )
        assert response.status_code == 204, response.text

    _revoke_during_rerank(
        api,
        inference_reranker_server,
        streamed_key,
        ranked_alias,
        withdraw_streamed_key,
        delete_key=True,
    )
    assert _primary_lsn(cluster) > before_lsn
    # A retry can report absence once the synchronous receiver has applied
    # the withdrawal. The promoted receiver must still reject this credential.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    retry = api.request_raw(
        "DELETE", f"{credentials}/{streamed_key['key_id']}", timeout=60
    )
    assert retry.status_code == 404, retry.text
    check_streamed_withdrawal(api)
    # Both keys inherited the same grants from the same account. The surviving
    # one can start and resume its own research but cannot take over this plan.
    pending.check_research_resume(
        api, sibling, prior=streamed_plan, withdrawn=streamed_key
    )
    pending.withdraw(cluster, answer_ids)
    check_revoked(api, denied)

    # A withdrawal takes effect locally before the disconnected standby
    # can confirm it. Check both the query and the administrator's receipt.
    api.s.headers["Authorization"] = f"Bearer {interrupted_key['encoded']}"
    check(api, status=200)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    path = f"{credentials}/{interrupted_key['key_id']}"
    before = _primary_lsn(cluster)
    _wait_for_primary_slot_applied(cluster, "standby-a", before)
    cluster.standby.stop()
    pending_reply = api.request_raw("DELETE", path, timeout=60)
    assert pending_reply.status_code == 503, pending_reply.status_code
    assert pending_reply.json() == {"code": "key_withdrawal_outcome_unknown"}
    committed = _primary_lsn(cluster)
    assert committed > before
    denied_locally = withdrawn_ranked_read(api, interrupted_key)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    # This key is already absent. Confirming it must neither append a
    # second event nor report a definite result with the receiver offline.
    still_pending = api.request_raw("DELETE", path, timeout=60)
    assert still_pending.status_code == 503, still_pending.status_code
    assert still_pending.json() == pending_reply.json()
    assert _primary_lsn(cluster) == committed
    cluster.standby.restart()
    _wait_for_standby_applied(cluster, committed, require_live_replication=True)
    _wait_for_primary_slot_applied(cluster, "standby-a", committed)
    confirmed = api.request_raw("DELETE", path, timeout=60)
    assert confirmed.status_code == 404, confirmed.status_code
    assert _primary_lsn(cluster) == committed
    promoted, _ = _promote_context_standby(cluster, committed, identity)
    _check_promoted_source_revocation(promoted, verify, denied, check_revoked)
    _record_revocation(
        request,
        "disconnected-key",
        pending_reply,
        denied_locally,
        still_pending,
        confirmed,
        withdrawn_ranked_read(promoted, interrupted_key),
    )
    check_streamed_withdrawal(promoted)
    pending.check_revoked(promoted, answer_ids)
    pending.check_research_resume(promoted, inherited_key, prior=research)
    pending.check_research_resume(
        promoted, sibling, prior=streamed_plan, withdrawn=streamed_key
    )
    reject_unreplicated_deletion(promoted)
    _as(promoted, "admin", AUTH_BOOTSTRAP_PASSWORD)
    blocked = promoted.request_raw("DELETE", row_policy)
    assert blocked.status_code == 503, blocked.text
    assert blocked.json()["code"] == "ha_mutation_not_replicated"
    assert blocked.json()["surface"] == "auth_row_filter"
    inherited = promoted.request_raw("DELETE", role_policy, timeout=30)
    assert inherited.status_code == 503, inherited.text
    assert inherited.json()["code"] == "ha_mutation_not_replicated"
    promoted.s.headers["Authorization"] = f"Bearer {inherited_key['encoded']}"
    check_filtered(promoted)
    promoted.s.headers["Authorization"] = f"Bearer {filtered_key['encoded']}"
    check_filtered(promoted)


def test_standby_promotion_preserves_artifact_source_access(
    ha_cluster, monkeypatch, echo_generator
):
    from index_alias_qualification import swap

    cluster = ha_cluster
    api = _setup_context_standby(cluster, monkeypatch, echo_generator)
    api.post(
        "/tables/outputs/indexes/brief_search",
        {"type": "full_text", "sources": [{"artifact": "brief", "field": "statement"}]},
    )
    api.post(
        "/tables/outputs/indexes/relations",
        {
            "type": "graph",
            "edge_types": [{"name": "cites"}],
            "source": {
                "artifact": "brief",
                "path": "$",
                "nodes": {"source": "{{ _doc.key }}", "target": "seeded"},
                "edge": {"type": "cites", "edge_id": "{{ _doc.key }}"},
            },
        },
    )
    source = {"org": "permitted", "title": "protected title", "layout": 1}
    documents = ("seeded", "current", "stale", "denied", "rebound")
    publications = {}

    def publish(keys, *, replicated):
        for table, rows in (
            ("inputs", {key: source for key in keys}),
            ("outputs", {key: {"source": key, "body": key} for key in keys}),
        ):
            if table == "outputs" and "rebound" in rows:
                rows["rebound"]["body"] = "initial binding"
            payload = {
                "inserts": rows,
                "sync_level": "write" if table == "inputs" else "enrichments",
            }
            if replicated:
                result = api.request_raw(
                    "POST", f"/tables/{table}/batch", json=payload, timeout=60
                )
                _wait_for_batch_durability(cluster, result)
            else:
                api.batch_write(table, payload)
        for key in keys:
            assert _wait_until(
                lambda: _statement(api, "outputs", key, "brief"), timeout=30
            )

    def projection(client, key):
        return client.get(f"/tables/outputs/documents/{key}?fields=body,_artifacts")

    ranked = {
        "full_text_index": "brief_search",
        "full_text_search": {"field": "statement", "match": "protected"},
        "highlight": {"fields": ["statement"]},
        "limit": 10,
    }

    alias = {**ranked, "full_text_index": "live"}

    def traversal(key):
        return {
            "graph_queries": {
                "walk": {
                    "index": "relations",
                    "traverse": {
                        "start": {"keys": [key]},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                    },
                }
            },
            "limit": 10,
        }

    walks = [traversal(key) for key in ("current", "stale", "denied")]

    # Only the second stage reads the protected graph. Exercise a reverse
    # expansion from a public ranked page and a count without returned rows.
    public_anchor = {
        "full_text_search": {"field": "body", "match": "seeded"},
        "fields": ["body"],
        "limit": 10,
    }
    incoming = {
        **public_anchor,
        "graph_queries": {
            "back": {
                "index": "relations",
                "traverse": {
                    "start": {"result_ref": "$query_results", "limit": 1},
                    "direction": "in",
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            }
        },
    }
    reachable_count = {
        "query": {
            "bool": {
                "filter": [
                    {
                        "reachable": {
                            "index": "relations",
                            "start": {"keys": ["current"]},
                            "edge_types": ["cites"],
                            "max_depth": 1,
                        }
                    }
                ]
            }
        },
        "count": True,
        "limit": 0,
    }

    def graph_match(*, compute):
        # Even when the projection only names public fields, a generated
        # edge and an evaluation-only input each require source access.
        query = {
            "graph_queries": {
                "links": {
                    "index": "relations",
                    "match": {
                        "anchor": "a",
                        "nodes": {"a": {}, "b": {}},
                        "edges": [{"from": "a", "to": "b", "types": ["cites"]}],
                    },
                    "return": {
                        "bindings": ["a", "b"],
                        "limit": 10,
                        "include_documents": True,
                        "fields": ["body"] if compute else ["body", "_artifacts.brief"],
                    },
                }
            },
            "limit": 10,
        }
        if compute:
            query["evaluate"] = {
                "graph_query": "links",
                "scope": "matches",
                "max_rows": 10,
                "compute": {
                    "owner": {"field": "a.document.body"},
                    "brief": {"field": "a.document._artifacts.brief.value"},
                },
            }
        return query

    projected = graph_match(compute=False)
    evaluated = graph_match(compute=True)

    refreshed = {
        **ranked,
        "full_text_search": {"field": "statement", "match": "refreshed"},
    }

    def derived_ready(client):
        response = client.request_raw("POST", "/tables/outputs/query", json=ranked)
        if response.status_code == 503:
            return False
        assert response.status_code == 200, response.text
        hits = response.json()["responses"][0]["hits"]["hits"]
        if len(hits) != len(documents):
            return False

        def part(value):
            return base64.urlsafe_b64encode(value.encode()).rstrip(b"=").decode()

        ids = {key: f"af1:asset:{part(key)}:{part('brief')}" for key in documents}
        assert {hit["_id"] for hit in hits} == set(ids.values())
        for hit in hits:
            assert any(
                "protected" in fragment["text"].lower()
                for fragment in hit["_highlights"]["statement"]
            )
        through_alias = client.post("/tables/outputs/query", alias)["responses"][0]
        assert {
            hit["_id"]: hit["_highlights"] for hit in through_alias["hits"]["hits"]
        } == {hit["_id"]: hit["_highlights"] for hit in hits}
        # Query the replacement term itself. Hydrating a stale posting from
        # the latest document could also return the updated source text.
        response = client.request_raw("POST", "/tables/outputs/query", json=refreshed)
        if response.status_code == 503:
            return False
        assert response.status_code == 200, response.text
        replacements = response.json()["responses"][0]["hits"]["hits"]
        if not replacements:
            return False
        assert [hit["_id"] for hit in replacements] == [ids["current"]]
        assert any(
            "refreshed" in fragment["text"].lower()
            for fragment in replacements[0]["_highlights"]["statement"]
        )
        for query in walks:
            response = client.request_raw("POST", "/tables/outputs/query", json=query)
            if response.status_code == 503:
                return False
            assert response.status_code == 200, response.text
            walk = response.json()["responses"][0]["graph_results"]["walk"]
            if {node["key"] for node in walk["nodes"]} != {"seeded"}:
                return False
        result = client.post("/tables/outputs/query", incoming)["responses"][0]
        assert [hit["_id"] for hit in result["hits"]["hits"]] == ["seeded"], result
        reverse = result["graph_results"]["back"]["nodes"]
        assert sorted(node["key"] for node in reverse) == sorted(documents[1:]), result
        counts = client.post("/tables/outputs/query", reachable_count)["responses"][0]
        assert counts["hits"]["total"]["value"] == 1, counts
        assert not counts["hits"].get("hits"), counts
        for query in (projected, evaluated):
            response = client.request_raw("POST", "/tables/outputs/query", json=query)
            if response.status_code == 503:
                return False
            assert response.status_code == 200, response.text
            links = response.json()["responses"][0]["graph_results"]["links"]
            rows = links["rows"]
            if sorted(row["a"]["key"] for row in rows) != sorted(documents):
                return False
            for row in rows:
                assert row["b"]["key"] == "seeded"
                for binding in row.values():
                    key = binding["key"]
                    expected = accepted[key] if query is projected else {"body": key}
                    assert binding["document"] == expected
            if query is evaluated:
                computed = links["computed"]
                assert sorted(item["owner"] for item in computed) == sorted(documents)
                for item in computed:
                    expected = accepted[item["owner"]]["_artifacts"]["brief"]["value"]
                    assert item["brief"] == expected
        return True

    def check_reports(client, *, allowed):
        retained = {}
        for key in documents:
            report = client.request_raw(
                "GET", f"/tables/outputs/documents/{key}/artifacts/brief/dependencies"
            )
            if allowed:
                assert report.status_code == 200, report.text
                expected_versions = 2 if key in ("current", "rebound") else 1
                data = report.json()
                versions = data["versions"]
                assert len(versions) == expected_versions
                assert "row_digest" not in report.text
                # Compare immutable manifests, not just counts reconstructed
                # independently from the promoted reader's reverse index.
                retained_versions = publications.setdefault(key, versions)
                assert versions == retained_versions, key
                latest = versions[0]
                assert latest["version"] == data["freshness"]["version"] > 0
                assert all(version["generation"] > 0 for version in versions)
                if key == "rebound":
                    assert versions[1] == original
                    assert latest["version"] > original["version"]
                    assert latest["output_digest"] != original["output_digest"]
                    assert latest["inputs"] == original["inputs"]
                retained[key] = sorted(version["version"] for version in versions)
            else:
                assert report.status_code == 403, report.text
                assert (
                    '"versions"' not in report.text and "protected" not in report.text
                )
        return retained

    def hidden_history(client, key):
        for suffix in ("", "?freshness=require_current&wait_timeout_ms=0"):
            response = client.request_raw(
                "GET",
                f"/tables/outputs/documents/{key}/artifacts/brief/dependencies"
                + suffix,
            )
            assert response.status_code == 404, response.text
            assert "versions" not in response.text and "pending" not in response.text

    def check_lineage(client, retained, *, scoped):
        # The refreshed point value is readable. Its older input image
        # cannot be proved against today's row, so the full report is not.
        if scoped:
            for key in ("current", "rebound"):
                hidden_history(client, key)
        # Reverse impact can release each authorized edge independently.
        # Keep a seeded control so an empty reverse index cannot pass.
        for key in documents:
            response = client.request_raw(
                "POST", "/tables/inputs/dependencies/impact", json={"key": key}
            )
            if scoped and key == "denied":
                assert response.status_code == 404, response.text
                assert "dependents" not in response.text
                continue
            assert response.status_code == 200, response.text
            assert (
                "evidence_ref" not in response.text
                and "row_digest" not in response.text
            )
            impact = response.json()
            expected = retained[key]
            if scoped and key in ("current", "rebound"):
                expected = expected[-1:]
            if scoped and key == "stale":
                expected = []
            assert impact["complete"] is (expected == retained[key]), impact
            assert sorted(
                (
                    row["table"],
                    row["key"],
                    row["artifact"],
                    row["version"],
                    row["historical"],
                )
                for row in impact["dependents"]
            ) == [
                ("outputs", key, "brief", version, version != retained[key][-1])
                for version in expected
            ], impact

    def denied_derived(client):
        public = client.post("/tables/outputs/query", public_anchor)["responses"][0]
        assert [hit["_id"] for hit in public["hits"]["hits"]] == ["seeded"], public
        assert "protected title" not in json.dumps(public)
        for query in (
            ranked,
            alias,
            {**alias, "count": True, "limit": 0},
            refreshed,
            projected,
            evaluated,
            incoming,
            reachable_count,
            *walks,
        ):
            response = client.request_raw("POST", "/tables/outputs/query", json=query)
            assert response.status_code == 403, response.text
            assert "protected" not in response.text and '"seeded"' not in response.text
            assert '"rows"' not in response.text and '"computed"' not in response.text
            assert (
                '"total"' not in response.text
                and '"graph_results"' not in response.text
            )

    def verify(client):
        _as(client, "admin", AUTH_BOOTSTRAP_PASSWORD)
        assert _wait_until(lambda: derived_ready(client), timeout=30)
        for key in documents:
            assert projection(client, key) == accepted[key], key
        check_reports(client, allowed=True)
        # An ordinary reader with both table grants must retain access
        # even when the original generator is offline after promotion.
        _as(client, "both_tables", "both_tables")
        assert derived_ready(client)
        retained = check_reports(client, allowed=True)
        check_lineage(client, retained, scoped=False)
        for key in documents:
            assert projection(client, key) == accepted[key], key
        # Exercise direct grants, inherited grants and a key issued before
        # role membership. They must all resolve the current source image.
        for credential in ("filtered", "role_reader", None):
            if credential is None:
                client.s.headers["Authorization"] = f"Bearer {reader_key['encoded']}"
            else:
                _as(client, credential, credential)
            denied_derived(client)
            check_lineage(client, retained, scoped=True)
            for key in ("seeded", "current", "rebound"):
                assert projection(client, key) == accepted[key], key
            for key in ("stale", "denied"):
                assert projection(client, key) == {"body": key}
        _as(client, "owner_only", "owner_only")
        check_reports(client, allowed=False)
        denied_derived(client)
        for key in documents:
            assert projection(client, key) == {"body": key}

    publish(documents[:1], replicated=False)
    swap(api.s, api.url, "outputs", "brief_search", "seed-brief")
    _create_user(api, "role_reader", [("inputs", "read"), ("outputs", "read")])
    reader = "/auth/v1/users/role_reader"
    reader_key = api.post(f"{reader}/api-keys", {"name": "before-membership"})
    api.put(
        "/auth/v1/subjects/role:source-reader/row-filters/inputs",
        {"term": {"org": "permitted"}},
    )
    api.post(f"{reader}/roles", {"role": "role:source-reader"})
    assert api.get(f"{reader}/row-filters") == []
    identity, check_revoked = _seed_context_standby(
        cluster, monkeypatch, api, projection
    )
    publish(documents[1:], replicated=True)
    accepted = {key: projection(api, key) for key in documents}
    _as(api, "filtered", "filtered")
    for key in documents:
        assert "protected title" in json.dumps(accepted[key]), key
        assert projection(api, key) == accepted[key], key

    def replace(table, key, row):
        response = api.request_raw(
            "POST",
            f"/tables/{table}/batch",
            json={
                "inserts": {key: row},
                "sync_level": "write" if table == "inputs" else "enrichments",
            },
            timeout=60,
        )
        _wait_for_batch_durability(cluster, response)

    # Change only a field outside the projection. The same scoped key,
    # predicate and selected title must not authorize the old publication.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    dependencies = "/tables/outputs/documents/rebound/artifacts/brief/dependencies"
    (original,) = api.get(dependencies)["versions"]
    (bound_input,) = original["inputs"]
    assert bound_input["key"] == "rebound" and bound_input["revision"]
    scoped_header = f"Bearer {reader_key['encoded']}"
    api.s.headers["Authorization"] = scoped_header
    assert projection(api, "rebound") == accepted["rebound"]
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    changed_row = {**source, "layout": 2}
    replace("inputs", "rebound", changed_row)
    assert projection(api, "rebound") == accepted["rebound"]
    api.s.headers["Authorization"] = scoped_header
    assert (
        api.get("/tables/inputs/documents/rebound?fields=org,title,layout")
        == changed_row
    )
    assert projection(api, "rebound") == {"body": "initial binding"}
    hidden_history(api, "rebound")

    # Force a new publication by changing the owner body, without changing
    # the source projection revision. It must survive replay with no model.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    replace("outputs", "rebound", {"source": "rebound", "body": "rebound"})
    assert _wait_until(
        lambda: (_statement(api, "outputs", "rebound", "brief") or "").startswith(
            "rebound\n"
        ),
        timeout=30,
    )
    accepted["rebound"] = projection(api, "rebound")
    assert "protected title" in json.dumps(accepted["rebound"])
    api.s.headers["Authorization"] = scoped_header
    assert projection(api, "rebound") == accepted["rebound"]
    hidden_history(api, "rebound")

    # Replace one streamed publication before the outage. The artifact ID
    # stays the same, so also check the indexed contents after promotion.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    updated = {**source, "title": "protected title refreshed"}
    replace("inputs", "current", updated)
    assert _wait_until(
        lambda: "refreshed" in (_statement(api, "outputs", "current", "brief") or ""),
        timeout=30,
    )
    accepted["current"] = projection(api, "current")
    assert _wait_until(lambda: derived_ready(api), timeout=30)
    _as(api, "filtered", "filtered")
    assert projection(api, "current") == accepted["current"]

    # Invalidation may schedule fresh work for changed source fingerprints.
    # Take the provider offline so it cannot recreate missing standby output.
    echo_generator.stop()

    # The selected title and row predicate still match. Only the recorded
    # source image distinguishes the stale output after replay.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    mutation = api.request_raw(
        "POST",
        "/tables/inputs/batch",
        json={
            "inserts": {
                "stale": {**source, "layout": 2},
                "denied": {**source, "org": "restricted"},
            },
            "sync_level": "write",
        },
        timeout=60,
    )

    def denied(client):
        check_reports(client, allowed=False)
        denied_derived(client)
        for key in documents:
            assert projection(client, key) == {"body": key}

    lsn, _ = _wait_for_batch_durability(cluster, mutation)
    verify(api)
    check_revoked(api, denied)
    promoted, _ = _promote_context_standby(cluster, lsn, identity)
    # Wait for failed regeneration to settle before checking retained
    # results. Replay must work without producing the missing data anew.
    _as(promoted, "admin", AUTH_BOOTSTRAP_PASSWORD)

    def recorded_failures():
        issues = promoted.post(
            "/tables/outputs/repair/issues", {"kind": "asset", "limit": 50}
        )["issues"]
        return {
            (issue["doc_key"], issue["index_name"])
            for issue in issues
            if issue["reason"] == "enrichment_failed"
        } == {
            (key, index)
            for key in ("stale", "denied")
            for index in ("brief_search", "relations")
        }

    assert _wait_until(recorded_failures, timeout=30)
    _check_promoted_source_revocation(promoted, verify, denied, check_revoked)


def test_standby_promotion_retains_applied_prefix_with_unacknowledged_tail(
    ha_cluster: HACluster,
):
    table_name = "ha_standby_pending"
    table_id = _bootstrap_table_standby(ha_cluster, table_name, recovery_workload=True)
    _submit_recovery_batch(ha_cluster, table_name, INITIAL_ROWS)
    with requests.Session() as session:
        assert_workload_state(
            session,
            f"{ha_cluster.primary.url}{DB_API_ROOT}",
            table_name,
            table_id,
            rows=INITIAL_ROWS,
        )
        assert_recovery_index(
            session,
            f"{ha_cluster.primary.url}{DB_API_ROOT}",
            table_name,
            expected={"first": ["doc:first"], "delete": ["doc:deleted"]},
        )
        # The HA mutation gate rejects the unclassified SQL POST before execution.
        sql = read_recovery_sql(
            session, f"{ha_cluster.primary.url}{DB_API_ROOT}", table_name
        )
        assert sql.status_code == 503, sql.text
        assert sql.json()["code"] == "ha_mutation_not_replicated", sql.text
        assert "rows" not in sql.json(), sql.text
        applied_lsn, _ = establish_recovery_prefix(
            session,
            f"{ha_cluster.primary.url}{DB_API_ROOT}",
            table_name,
            table_id,
            lambda response: _wait_for_batch_durability(ha_cluster, response),
        )

    ha_cluster.standby.stop()
    # Keep the standby offline until the old primary has stopped so the
    # locally committed tail cannot receive a remote-apply acknowledgement.
    tail_key = "doc:pending-tail"
    tail = ha_cluster.primary.submit_batch_response(
        table_name,
        {"inserts": {tail_key: {"title": "local only"}}, "sync_level": "write"},
    )
    assert tail.status_code == 503
    assert (
        tail.text
        == "write committed locally; standby durability acknowledgment pending"
    )
    assert ha_cluster.primary.lookup_key(table_name, tail_key) == {
        "title": "local only"
    }
    tail_lsn = _primary_lsn(ha_cluster)
    assert tail_lsn > applied_lsn
    ha_cluster.primary.stop()

    ha_cluster.standby.restart()
    replay = _wait_for_standby_applied(ha_cluster, applied_lsn)
    assert replay["received_lsn"] == replay["applied_lsn"] == applied_lsn
    assert (
        _wait_for_standby_lookup(ha_cluster, table_name, "doc:first")
        == UPDATED_ROWS["doc:first"]
    )
    with requests.Session() as session:
        assert_strong_document_reads_unavailable(
            session, f"{ha_cluster.standby.url}{DB_API_ROOT}", table_name, "doc:first"
        )

    fence_request = {
        **_promotion_fence_request(ha_cluster, tail_lsn),
        "observed_lsn": applied_lsn,
        "force": True,
    }
    fenced = ha_cluster.standby.admin_post("/fence", fence_request)
    assert fenced["receipt"]["observed_lsn"] == applied_lsn
    assert fenced["receipt"]["required_lsn"] == tail_lsn
    promoted = ha_cluster.standby.admin_post("/promotion/current-fence", {})
    assert promoted["promotion"]["forced"] is True
    assert promoted["promotion"]["data_loss_possible"] is True
    assert promoted["promotion"]["switch_lsn"] == applied_lsn + 1

    with requests.Session() as session:
        assert_recovered_workload(
            session,
            f"{ha_cluster.standby.url}{DB_API_ROOT}",
            table_name,
            table_id,
            extra_deleted_keys=(tail_key,),
        )


def test_forced_promotion_receipt_records_lossy_runtime_evidence(ha_cluster: HACluster):
    ha_cluster.standby.start(enable_replication=False)
    _assert_admin_requires_bearer(ha_cluster.standby, "/status")

    required_lsn = 1
    forced_request = {
        "generation": 1,
        "identity": _whole_instance_identity(ha_cluster),
        "old_primary_id": ha_cluster.primary.node_id,
        "promoted_node_id": ha_cluster.standby.node_id,
        "new_timeline_id": ha_cluster.standby.timeline_id + 1,
        "new_epoch": ha_cluster.standby.epoch + 1,
        "required_lsn": required_lsn,
        "observed_lsn": 0,
        "force": True,
        "reason": "ha-standby-forced-e2e",
    }

    fence = ha_cluster.standby.admin_post("/fence", forced_request)
    _assert_action_receipt(
        fence,
        action_id="fence_acquire:standby-a",
        action_kind="fence_acquire",
        target="standby-a",
        state="applied",
        node_id="standby-a",
    )
    assert fence["receipt"]["forced"] is True
    assert fence["receipt"]["required_lsn"] == required_lsn
    assert fence["receipt"]["observed_lsn"] == 0
    assert fence["receipt"]["generation"] == forced_request["generation"]
    assert fence["receipt"]["token"]

    assessment = ha_cluster.standby.admin_post(
        "/promotion/assess",
        {
            "required_lsn": required_lsn,
            "fencing_confirmed": False,
            "force": False,
            "use_current_fence": True,
        },
    )
    _assert_action_receipt(
        assessment,
        action_id="promotion_assess:standby-a",
        action_kind="promotion_assess",
        target="standby-a",
        state="assessed",
        node_id="standby-a",
    )
    assert assessment["assessment"]["can_promote"] is True
    assert assessment["assessment"]["force"] is True
    assert assessment["assessment"]["mode"] == "lossy"
    assert assessment["assessment"]["data_loss_possible"] is True
    assert assessment["assessment"]["safe"] is False
    assert assessment["assessment"]["requires_force"] is False

    promoted = ha_cluster.standby.admin_post("/promotion/current-fence", {})
    _assert_action_receipt(
        promoted,
        action_id="promotion:standby-a",
        action_kind="promotion",
        target="standby-a",
        state="applied",
        node_id="standby-a",
    )
    assert promoted["forced"] is True
    assert promoted["fence_generation"] == fence["receipt"]["generation"]
    assert promoted["fence_token"] == fence["receipt"]["token"]
    assert promoted["assessment"]["mode"] == "lossy"
    assert promoted["assessment"]["data_loss_possible"] is True
    assert promoted["assessment"]["safe"] is False
    assert promoted["promotion"]["node_id"] == "standby-a"
    assert promoted["promotion"]["new_identity"]["timeline_id"] == 2
    assert promoted["promotion"]["new_identity"]["epoch"] == 2
    assert promoted["promotion"]["switch_lsn"] == required_lsn
    assert promoted["promotion"]["forced"] is True
    assert promoted["promotion"]["data_loss_possible"] is True


def test_ha_sql_automatic_constraint_names_use_durable_catalog(tmp_path: Path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"Antfly binary not found: {binary}")
    node = HAStandaloneNode(
        binary=binary,
        root=tmp_path.resolve(),
        role="primary",
        node_id="primary-a",
        cluster_id=100,
        timeline_id=1,
        epoch=1,
    )
    try:
        node.start()

        def sql(statement):
            response = requests.post(
                node.url + DB_API_ROOT + "/sql",
                json={"statement": statement},
                timeout=30,
            )
            assert response.status_code == 200, response.text
            return response.json()

        sql("CREATE TABLE holder(id TEXT CONSTRAINT automatic_pkey PRIMARY KEY)")
        sql("CREATE TABLE automatic(id TEXT PRIMARY KEY)")
        sql("INSERT INTO automatic(id) VALUES ('first')")
        assert sql("SELECT id FROM automatic")["rows"] == [["first"]]
        sql("CREATE TABLE IF NOT EXISTS automatic(id TEXT PRIMARY KEY)")
        # Existing-table rejection must not combine this target with 256
        # backing-index names in a catalog request limited to 256 identities.
        sql(
            "CREATE TABLE IF NOT EXISTS automatic("
            + ",".join(f"c{i} BIGINT UNIQUE" for i in range(256))
            + ")"
        )
        # Names and source epochs survive restart without a standalone
        # relation-publication coordinator running on this HA owner.
        node.restart()
        sql("CREATE TABLE another(id TEXT PRIMARY KEY)")
        assert sql("SELECT id FROM automatic")["rows"] == [["first"]]
    finally:
        node.close()
