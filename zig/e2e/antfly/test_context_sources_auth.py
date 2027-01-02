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

"""Context sources with authentication and row policies.

Context reads run in the background as the principal that declared the
enrichment, so the declarer's row filter on each source table must narrow
what generated artifacts can contain. Dependency and impact reads expose
lineage, so they honor the caller's table permissions and row policies.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import json
import os
import secrets
import threading
from concurrent.futures import Future
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    internal_service_headers,
    ready_index_status,
    resolve_binary_path,
)
from encrypted_volumes import encrypted_image, record_volume_evidence
from helpers import create_index_with_retry
from index_alias_qualification import swap
from test_auth import (  # noqa: F401 - pytest fixtures
    AUTH_BOOTSTRAP_PASSWORD,
    AuthApi,
    SplitAuthServer,
    StandaloneAuthServer,
    _basic_auth,
    _wait_until,
    auth_api,
    stateful_auth_api,
)
from test_context_sources import (  # noqa: F401 - pytest fixtures
    _enrichment,
    _statement,
    _statement_containing,
    _statement_from_row,
    echo_generator,
)
from test_tenant_failover import _quepaxa_case, tenant_cluster  # noqa: F401 - pytest fixture

NUM_SHARDS = 3


class _EncryptedArtifactApi(AuthApi):
    """Record source values actually written by each case for the cold disk scan."""

    def __init__(self, server, *, api_url=None):
        super().__init__(api_url or server.api_url, server)
        self.markers = set()

    def batch_write(self, table_name, payload):
        result = super().batch_write(table_name, payload)
        for document in payload.get("inserts", {}).values():
            title = document.get("title")
            if isinstance(title, str) and len(title) >= 8:
                self.markers.add(title.encode())
        return result


class _ReplicatedArtifactApi(_EncryptedArtifactApi):
    def __init__(self, cluster):
        super().__init__(cluster, api_url=cluster.data_api_urls[0])

    def create_table(self, table_name, payload=None, *, empty=False):
        from test_backup_restore import _create_cluster_table_when_admitted

        definition = payload or {"num_shards": 1}
        table = _create_cluster_table_when_admitted(
            self._server, self.s, table_name, definition
        )
        assert _wait_until(
            lambda: self._server.fully_replicated_topology(
                table_name, shard_count=definition["num_shards"]
            )
        )
        if definition["num_shards"] > 1:
            # A never-written group has no apply-store envelope. Commit a
            # nonmatching row to each shard so every projection is audited.
            probes = {}
            for row in self._server.last_metadata_snapshots[0]["ranges"]:
                if int(row["table_id"]) != int(table["table_id"]):
                    continue
                key = (row["start_key"] or "0000") + "-disk-probe"
                assert row["end_key"] is None or key < row["end_key"]
                probes[key] = {"title": secrets.token_hex(24)}
            assert len(probes) == definition["num_shards"]
            self.batch_write(table_name, {"inserts": probes, "sync_level": "write"})
            if empty:
                # Exercise index admission on empty tables while retaining
                # encrypted apply stores and marker checks on every voter.
                self.batch_write(
                    table_name, {"deletes": list(probes), "sync_level": "write"}
                )
        return table

    def audit_groups(self):
        # Only retry metadata collection. All three voters must agree in
        # the same probe before we stop data nodes and inspect their stores.
        self._server.assert_processes_alive()
        snapshots = self._server.metadata_snapshots(request_timeout_s=3)
        if len(snapshots) != 3 or any(snap is None for snap in snapshots):
            return None
        groups = [{row["group_id"] for row in snap["ranges"]} for snap in snapshots]
        return groups[0] if groups[0] == groups[1] == groups[2] else None

    def restart(self):
        from test_tenant_failover import _stop

        cluster = self._server
        for metadata in (False, True):
            for index in range(3):
                _stop(cluster, metadata, index)
        for metadata in (True, False):
            cluster.restart_crashed_nodes(metadata=metadata, indices=range(3))
        assert _wait_until(cluster.all_data_nodes_registered, timeout=45)


_artifact_backends = (
    "directory",
    "encrypted-raft",
    "encrypted-volume",
    "encrypted-quepaxa",
)
_replicated_artifact_backends = pytest.mark.parametrize(
    "derived_artifact_auth_api",
    _artifact_backends,
    indirect=True,
)


def _projection_cases(*, ranked_graph=False):
    fields = ("num_shards", "derived_artifact_auth_api", "populated")
    cases = [
        (shards, backend, False, f"{shards}-{backend}")
        for shards in (1, NUM_SHARDS)
        for backend in _artifact_backends
    ]
    cases.append(
        (NUM_SHARDS, "encrypted-quepaxa", True, "3-populated-encrypted-quepaxa")
    )
    params = [
        pytest.param(
            shards, backend, populated, *((False,) if ranked_graph else ()), id=name
        )
        for shards, backend, populated, name in cases
    ]
    if ranked_graph:
        fields += ("ranked_graph",)
        params.extend(
            pytest.param(1, backend, False, True, id=f"ranked-graph-{backend}")
            for backend in ("encrypted-raft", "encrypted-quepaxa")
        )
    return pytest.mark.parametrize(
        fields, params, indirect=["derived_artifact_auth_api"]
    )


class _ProjectionTable:
    def __init__(self, api, name, shards, populated):
        self.api = api
        self.name = name
        self.shards = shards
        self.populated = populated
        definition = {"num_shards": shards}
        if isinstance(api, _ReplicatedArtifactApi):
            api.create_table(name, definition, empty=not populated)
        else:
            assert not populated
            api.create_table(name, definition)

    def create_index(self, index, payload):
        # The live probe rows have no eligible embedding field. Require
        # explicit partial coverage only for this backfill scenario.
        if self.populated and payload["type"] == "embeddings":
            payload = dict(payload, coverage_policy="partial")
        create_index_with_retry(self.api, self.name, index, payload)
        if not self.populated:
            return

        last = None

        def ready():
            nonlocal last
            last = self.api.request_raw(
                "GET", f"/tables/{self.name}/indexes/{index}", timeout=10
            )
            if last.status_code == 503:
                return False
            last.raise_for_status()
            info = last.json()
            if ready_index_status(info, until="queryable") is None:
                return False
            if payload["type"] != "embeddings":
                return True
            # A partial vector snapshot can serve an empty result before its
            # producers have accounted for the title-only probe on each shard.
            status = ready_index_status(info, until="complete")
            return status is not None and _probe_coverage_complete(status, self.shards)

        # Require each projection to serve before another catalog update
        # or foreground write can wake a stalled worker.
        if not _wait_until(ready, timeout=60, interval=0.5):
            progress = _projection_status(self.api, self.name, index, response=last)
            pytest.fail(f"projection {index} did not finish backfill: {progress}")


def _probe_coverage_complete(status, shards):
    # The shared status reader also accepts immutable deployments without
    # revision receipts. These mounted projections always carry both.
    if any(
        type(status.get(field)) is not int
        for field in ("published_revision", "target_revision")
    ):
        return False
    if (
        type(status.get("searchable_vectors")) is not int
        or status["searchable_vectors"] != 0
    ):
        return False
    coverage = status.get("coverage")
    if not isinstance(coverage, dict) or coverage.get("policy") != "partial":
        return False
    if (
        coverage.get("healthy") is not True
        or coverage.get("observation_complete") is not True
    ):
        return False
    expected = {
        "source_total": shards,
        "covered": shards,
        "skipped": shards,
        "produced": 0,
        "terminal_failed": 0,
        "pending": 0,
    }
    return all(
        type(coverage.get(k)) is int and coverage[k] == v for k, v in expected.items()
    )


def _restart_artifact_cluster(api):
    if isinstance(api, _ReplicatedArtifactApi):
        api.restart()
    else:
        api._server.restart()


def _setup_unavailable(response):
    """Recognize only documented transient envelopes during fixture setup."""
    if response.status_code != 503:
        return None
    body = response.json()
    if not isinstance(body, dict) or body.get("retryable") is not True:
        return None
    for code, message in (
        ("distributed_query_unavailable", "distributed query unavailable"),
        (
            "storage_read_temporarily_unavailable",
            "storage read temporarily unavailable",
        ),
        ("index_rebuilding", "required index is rebuilding"),
    ):
        if body == {"code": code, "message": message, "retryable": True}:
            return code
    return None


def _public_projection_control(read, *, cold=False, initial=False):
    # Registration can precede distributed read readiness. Initial index
    # backfill has a different transient. Neither applies to warm reads.
    assert not (cold and initial)
    pending = "index_rebuilding" if initial else "distributed_query_unavailable"

    def probe():
        response = read()
        if (cold or initial) and _setup_unavailable(response) == pending:
            return None
        assert response.status_code == 200, (pending, response.status_code)
        return response

    response = _wait_until(probe, timeout=30) if cold or initial else probe()
    assert response is not None, f"public projection control unavailable: {pending}"
    return response


@pytest.mark.parametrize("phase", ["initial", "cold"])
def test_public_graph_control_only_waits_for_matching_readiness(phase):
    from unittest.mock import Mock

    distributed = {
        "code": "distributed_query_unavailable",
        "message": "distributed query unavailable",
        "retryable": True,
    }
    rebuilding = {
        "code": "index_rebuilding",
        "message": "required index is rebuilding",
        "retryable": True,
    }
    pending, other = distributed, rebuilding
    if phase == "initial":
        pending, other = rebuilding, distributed
    unavailable = Mock(status_code=503)
    unavailable.json.return_value = pending
    success = Mock(status_code=200)
    read = Mock(side_effect=[unavailable, success])
    assert _public_projection_control(read, **{phase: True}) is success
    for wait, status, body in (
        (False, 503, pending),
        (True, 503, other),
        (True, 503, dict(pending, graph_results={})),
        (True, 503, dict(pending, retryable=False)),
        (True, 403, pending),
        (True, 504, pending),
    ):
        failure = Mock(status_code=status)
        failure.json.return_value = body
        read = Mock(side_effect=[failure, success])
        with pytest.raises(AssertionError):
            _public_projection_control(read, **{phase: wait})
        read.assert_called_once_with()


def _projection_status(api, table, index, *, response=None):
    # Do not dump protected documents, credentials or worker logs on timeout.
    if response is None:
        response = api.request_raw(
            "GET", f"/tables/{table}/indexes/{index}", timeout=10
        )
    if response.status_code != 200:
        return {"http_status": response.status_code}
    status = response.json().get("status") or {}
    progress = {
        field: status.get(field)
        for field in (
            "reported_groups",
            "expected_groups",
            "rebuilding",
            "published_revision",
            "target_revision",
            "replay_applied_sequence",
            "replay_target_sequence",
            "total_indexed",
            "searchable_vectors",
            "edge_count",
        )
        if type(status.get(field)) in (int, bool)
    }
    for field, allowed in (
        ("backfill_state", ("ready", "running", "retrying", "failed", "degraded")),
        ("index_repair_status", ("rebuilding", "waiting", "paused", "failed")),
        ("readiness_state", ("pending", "queryable_partial", "ready", "failed")),
    ):
        if status.get(field) in allowed:
            progress[field] = status[field]
    # Only the service's milestone vocabulary may leave the protected cluster.
    for field in ("queryable", "complete"):
        milestone = (status.get("milestones") or {}).get(field) or {}
        if type(milestone.get("reached")) is bool:
            progress[field] = milestone["reached"]
        blockers = milestone.get("blockers")
        if isinstance(blockers, list):
            progress[f"{field}_blockers"] = [
                name
                for name in (
                    "failure",
                    "runtime_observation",
                    "shard_observation",
                    "target_observation",
                    "incarnation",
                    "repair",
                    "source_coverage",
                    "replay",
                    "publication",
                )
                if name in blockers
            ]
    for section, keys in (
        (
            "coverage",
            (
                "source_total",
                "covered",
                "produced",
                "skipped",
                "terminal_failed",
                "pending",
                "healthy",
                "observation_complete",
                "config_mismatch_group_count",
            ),
        ),
        ("publication", ("target_vectors", "searchable_vectors", "complete")),
        (
            "enrichment_runtime",
            (
                "applied_sequence",
                "target_sequence",
                "retryable_error_count",
                "retrying",
            ),
        ),
    ):
        summary = status.get(section) or {}
        progress[section] = {
            k: summary[k] for k in keys if type(summary.get(k)) in (int, bool)
        }
    if isinstance(api, _ReplicatedArtifactApi):
        # Only report known runtime categories, never log text or row keys.
        progress["worker_errors"] = [
            _worker_error_counts(path) for path in api._server.data_log_paths
        ]
    return progress


@pytest.mark.parametrize("sparse", [False, True], ids=["dense", "sparse"])
def test_populated_projection_waits_for_all_skips_before_next_index(sparse):
    from unittest.mock import Mock, patch

    api = Mock(spec=_ReplicatedArtifactApi)
    api._server = Mock(data_log_paths=())
    table = _ProjectionTable(api, "outputs", NUM_SHARDS, populated=True)
    coverage = dict(
        policy="partial",
        healthy=True,
        observation_complete=True,
        source_total=3,
        skipped=3,
        covered=3,
        produced=0,
        terminal_failed=0,
        pending=0,
    )
    reached = {"reached": True, "blockers": []}
    status = dict(
        coverage=coverage,
        readiness_state="ready",
        pending_reasons=[],
        published_revision=48,
        target_revision=48,
        searchable_vectors=0,
        milestones={"queryable": reached, "complete": reached},
    )
    pending = dict(
        status,
        readiness_state="queryable_partial",
        milestones=dict(
            status["milestones"],
            complete={
                "reached": False,
                "blockers": ["replay", "publication", "private-key"],
            },
        ),
        backfill_state="private-value",
        edge_count="private-row",
    )
    response = api.request_raw.return_value
    response.status_code = 200

    def poll(probe, *, timeout, interval):
        assert (timeout, interval) == (60, 0.5)
        for observation in (
            pending,
            dict(status, published_revision=45),
            dict(status, published_revision=None, target_revision=None),
            dict(status, searchable_vectors=1),
            dict(status, coverage=dict(coverage, skipped=2, covered=2, pending=1)),
            dict(status, coverage=dict(coverage, source_total=2, skipped=2, covered=2)),
            dict(status, coverage=dict(coverage, terminal_failed=1)),
            dict(status, coverage=dict(coverage, produced=False)),
            dict(status, coverage=dict(coverage, observation_complete=False)),
        ):
            response.json.return_value = {"status": observation}
            assert not probe()
        response.json.return_value = {"status": status}
        return probe()

    payload = {"type": "embeddings", "sparse": sparse}
    with patch(__name__ + "._wait_until", side_effect=poll):
        table.create_index("seed", payload)
    api.post.assert_called_once_with(
        "/tables/outputs/indexes/seed", dict(payload, coverage_policy="partial")
    )
    assert "coverage_policy" not in payload

    response.json.return_value = {"status": pending}
    api.request_raw.reset_mock()
    with patch(__name__ + "._wait_until", side_effect=lambda probe, **_: probe()):
        with pytest.raises(pytest.fail.Exception) as failure:
            table.create_index("seed", payload)
    api.request_raw.assert_called_once()
    diagnostic = str(failure.value)
    assert "complete_blockers" in diagnostic
    assert "replay" in diagnostic and "publication" in diagnostic
    assert "private-" not in diagnostic


def _worker_error_counts(path):
    categories = (
        "ArtifactCatalogDrift",
        "ArtifactDependencyFailed",
        "ArtifactPublicationPending",
        "EnrichmentSourceChanged",
        "ContextDependencyNotOwner",
        "ContextSourcesUnsupportedInOrderedPublication",
        "SqlStatementReadUnavailable",
        "SqlWriteCapacityUnavailable",
        "DeadlineExceeded",
        "ReadUnavailable",
        "StorageKernelFailure",
        "StorageReadTemporarilyUnavailable",
        "NotLeader",
        "WriterLocked",
    )
    counts = {}
    with path.open("rb") as stream:
        for line in stream:
            if b"public artifact enrichment local apply failed " in line:
                category = "apply_failed"
            elif (
                b"public artifact enrichment structural reconcile enqueue failed "
                in line
            ):
                category = "reconcile_failed"
            elif b"structural reconcile requires action " in line:
                category = "reconcile_stopped"
            elif b"structural reconcile deferred " in line:
                category = "reconcile_deferred"
            elif b"QuePaxa follower stopped group=" in line:
                category = "follower_stopped"
            elif b"err=ApplicationRecoveryRequired" in line:
                category = "recovery_required"
            elif b"ordered artifact plan mismatch " in line:
                category = (
                    "catalog_mismatch"
                    if b"catalog_matches=false" in line
                    else "plan_mismatch"
                )
            elif b"context source capture deferred " in line or (
                b"enrichment " in line and (b"failure" in line or b"failed" in line)
            ):
                code = line.rstrip().rsplit(b": ", 1)[-1]
                category = next(
                    (name for name in categories if name.encode() == code), "other"
                )
            else:
                continue
            if category == "ArtifactCatalogDrift":
                if b"enrichment worker failed:" in line:
                    category = "catalog_drift_worker_stopped"
                elif b"transient failure, will retry:" in line:
                    category = "catalog_drift_retry"
            counts[category] = counts.get(category, 0) + 1
    return counts


def test_projection_error_counts_exclude_unrecognized_log_data(tmp_path):
    log = tmp_path / "worker.log"
    log.write_bytes(
        b"warning: enrichment pipeline transient failure, will retry: ArtifactCatalogDrift\n"
        b"error: enrichment worker failed: ArtifactCatalogDrift\n"
        b"warning: enrichment request failed index=private: ArtifactCatalogDrift\n"
        b"warning: enrichment request failed index=private: private-value\xff\n"
        b"warning: unrelated request failed: WriterLocked\n"
        b"error: public artifact enrichment local apply failed table=private artifact=private err=private\n"
        b"warning: public artifact enrichment structural reconcile enqueue failed table=private\n"
        b"error: structural reconcile requires action table=private err=private\n"
        b"warning: structural reconcile deferred table=private failures=1 err=private\n"
        b"warning: context source capture deferred artifact=private doc_key_bytes=5: SqlStatementReadUnavailable\n"
        b"warning: context source capture deferred artifact=private doc_key_bytes=5: private-input\n"
        b"warning: context source capture deferred artifact=private doc_key_bytes=5: ContextDependencyNotOwner\n"
        b"warning: QuePaxa follower stopped group=1 voter=5 source=4 err=private\n"
        b"warning: background durable job failed owner=1 err=ApplicationRecoveryRequired\n"
        b"warning: enrichment request failed index=private: ArtifactDependencyFailed\n"
        b"info: ordered artifact plan mismatch mode=census catalog_matches=false plan_matches=true\n"
        b"info: ordered artifact plan mismatch mode=census catalog_matches=true plan_matches=false\n"
    )
    assert _worker_error_counts(log) == {
        "ArtifactCatalogDrift": 1,
        "catalog_drift_retry": 1,
        "follower_stopped": 1,
        "recovery_required": 1,
        "catalog_drift_worker_stopped": 1,
        "ArtifactDependencyFailed": 1,
        "catalog_mismatch": 1,
        "plan_mismatch": 1,
        "SqlStatementReadUnavailable": 1,
        "ContextDependencyNotOwner": 1,
        "apply_failed": 1,
        "reconcile_failed": 1,
        "reconcile_stopped": 1,
        "reconcile_deferred": 1,
        "other": 2,
    }


def _artifact_metadata(api):
    if isinstance(api, _ReplicatedArtifactApi):
        snapshot = api._server.metadata_snapshot_response(0, request_timeout_s=5)
    else:
        snapshot = requests.get(
            f"{api._server._server.metadata_admin_url}/metadata/v1/admin/snapshot",
            timeout=5,
        )
    snapshot.raise_for_status()
    return snapshot.json()


def _physical_table(api, table_id):
    return next(
        row["name"]
        for row in _artifact_metadata(api)["tables"]
        if int(row["table_id"]) == int(table_id)
    )


def _source_markers(markers):
    from recovery_files import embedded_markers

    assert markers, "expected at least one source value to check on disk"
    return {
        part
        for raw in markers
        for part in (embedded_markers(raw) if len(raw) >= 16 else (raw,))
    }


def _verify_raft_table_keys(server, rings, markers):
    from test_backup_restore import (
        _assert_markers_absent,
        _raft_directory_inventory,
        _verify_directory_key,
    )

    runtime = server._server
    snapshot = requests.get(
        f"{runtime.metadata_admin_url}/metadata/v1/admin/snapshot", timeout=5
    )
    snapshot.raise_for_status()
    catalog = snapshot.json()
    tables = {int(table["table_id"]) for table in catalog["tables"]}
    groups = {int(row["group_id"]): int(row["table_id"]) for row in catalog["ranges"]}
    assert tables and tables == set(groups.values()), server.debug_logs()
    runtime.pause()
    root = runtime.replica_root
    identity = (root / "root_identity.checkpoint").read_bytes()
    observed = set()
    # StatefulAntflyServer starts the data process as node 2.
    for role, entries in _raft_directory_inventory(root, 2, groups, identity):
        for directory, binding in entries:
            report = _verify_directory_key(
                runtime.binary, directory, binding, rings[role], role
            )
            assert report["store_id"] not in observed
            observed.add(report["store_id"])
    # Apply root and transaction sessions each own a key, plus the
    # per-group apply, WAL, table and change-journal keys.
    assert len(observed) == 4 * len(groups) + 2
    _assert_markers_absent(root, _source_markers(markers))


def _record_mounted_root(request, volume, root):
    assert volume.is_mount() and root.stat().st_dev == volume.stat().st_dev
    record_volume_evidence(request)


@pytest.fixture(params=("directory", "encrypted-raft", "encrypted-volume"))
def derived_artifact_auth_api(request, monkeypatch, tmp_path):
    yield from _derived_artifact_api(request, monkeypatch, tmp_path)


@pytest.fixture(params=("encrypted-raft", "encrypted-volume", "encrypted-quepaxa"))
def passage_artifact_api(request, monkeypatch, tmp_path, echo_generator):  # noqa: F811
    # The server owns the connection. An agent request only selects the
    # model and projected passage field, never a destination URL or key.
    monkeypatch.delenv("ANTFLY_INFERENCE_API_KEY", raising=False)
    yield from _derived_artifact_api(
        request, monkeypatch, tmp_path, inference_api_url=echo_generator.url
    )


def _derived_artifact_api(request, monkeypatch, tmp_path, *, inference_api_url=None):
    if request.param == "directory":
        yield request.getfixturevalue("stateful_auth_api")
        return

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or Path(binary).name != "antfly":
        pytest.skip("requires the packaged antfly CLI")
    if request.param == "encrypted-quepaxa":
        if os.environ.get("ANTFLY_E2E_QUEPAXA") != "1":
            pytest.skip("set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification")
        from test_backup_restore import (
            _assert_quepaxa_table_protection,
            _quepaxa_session_keys,
        )
        from test_tenant_failover import TenantCluster, _stop

        monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
        _quepaxa_session_keys(monkeypatch, tmp_path)
        cluster = TenantCluster(
            binary,
            backend="quepaxa",
            root_parent=tmp_path,
            protect_quepaxa_replica=True,
            inference_api_url=inference_api_url,
        )
        try:
            api = _ReplicatedArtifactApi(cluster)
            yield api
            groups = _wait_until(api.audit_groups, timeout=30)
            assert groups, "metadata voters did not agree on groups for storage audit"
            for index in range(len(cluster.data_procs)):
                _stop(cluster, False, index)
            # A serving majority can hide a failed follower. Check every
            # stopped voter before accepting its storage coverage.
            for path in cluster.data_log_paths:
                counts = _worker_error_counts(path)
                assert not counts.get("follower_stopped"), counts
                assert not counts.get("recovery_required"), counts
            _assert_quepaxa_table_protection(
                cluster, groups, _source_markers(api.markers)
            )
            request.node.user_properties.append(
                ("quepaxa_derived_storage", "authenticated-and-scanned")
            )
        finally:
            cluster.stop()
        return
    if request.param == "encrypted-raft":
        rings = {}
        for role in ("PRIMARY", "DATA", "DATA_SNAPSHOT", "WAL"):
            ring = tmp_path / f"{role}.json"
            ring.touch(mode=0o600)
            ring.write_text(
                json.dumps(
                    {
                        "active": role,
                        "keys": [{"id": role, "key": secrets.token_hex(32)}],
                    }
                )
            )
            rings[role] = ring
            monkeypatch.setenv(f"ANTFLY_RAFT_{role}_KEYRING", str(ring))

        monkeypatch.setenv("ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE", secrets.token_hex(16))
        server = SplitAuthServer(
            binary, "127.0.0.1", 0, inference_api_url=inference_api_url
        )
        try:
            api = _EncryptedArtifactApi(server)
            yield api
            _verify_raft_table_keys(server, rings, api.markers)
            request.node.user_properties.append(
                ("raft_derived_storage", "authenticated-and-scanned")
            )
        finally:
            server.stop()
        return

    with encrypted_image("derived-artifacts") as volume, monkeypatch.context() as env:
        env.setenv("TMPDIR", str(volume))
        server = SplitAuthServer(
            binary,
            "127.0.0.1",
            0,
            root_parent=volume,
            inference_api_url=inference_api_url,
        )
        try:
            _record_mounted_root(request, volume, server._server.root)
            yield AuthApi(server.api_url, server)
        finally:
            server.stop()


def _as(api: AuthApi, user: str, password: str) -> None:
    api.s.headers["Authorization"] = _basic_auth(user, password)


def _create_user(api: AuthApi, name: str, policies: list[tuple[str, ...]]) -> None:
    api.post(
        f"/auth/v1/users/{name}",
        {
            "password": name,
            "initial_policies": [
                {
                    "resource": policy[0],
                    "resource_type": policy[2] if len(policy) > 2 else "table",
                    "type": policy[1],
                }
                for policy in policies
            ],
        },
    )


def _artifact_owner_url(api: AuthApi, table_id: int, key: str) -> str:
    snapshot = _artifact_metadata(api)
    physical_name = next(
        quote(table["name"], safe="")
        for table in snapshot["tables"]
        if int(table["table_id"]) == int(table_id)
    )
    group_id = next(
        item["group_id"]
        for item in snapshot["ranges"]
        if int(item["table_id"]) == int(table_id)
        and item["start_key"] <= key
        and (item["end_key"] is None or key < item["end_key"])
    )
    return (
        f"{api.url.removesuffix('/db/v1')}/internal/v1/groups/{group_id}"
        f"/tables/{physical_name}/documents/%00relational_control"
    )


def _artifact_capture_params(key: str, name: str) -> dict:
    return {
        "read_consistency": "read_index",
        "_relational_topology": json.dumps(
            {
                "mode": "context_read",
                "context": {"op": "artifact_inputs", "key": key, "names": [name]},
            },
            separators=(",", ":"),
        ),
    }


def _artifact_row_manifest(owner_url: str, key: str, name: str) -> dict | None:
    manifest = _artifact_publication_manifest(owner_url, key, name)
    return manifest if manifest and manifest["format"] in (3, 4) else None


def _artifact_owner_read(owner_url: str, context: dict) -> dict | list | None:
    response = requests.get(
        owner_url,
        headers=internal_service_headers(),
        params={
            "read_consistency": "read_index",
            "_relational_topology": json.dumps(
                {"mode": "context_read", "context": context},
                separators=(",", ":"),
            ),
        },
        timeout=5,
    )
    if response.status_code == 503:
        return None
    assert response.status_code == 200, response.text
    return response.json()


def _artifact_projection_evidence(owner_url: str, key: str, name: str) -> dict | None:
    result = _artifact_owner_read(
        owner_url,
        {
            "op": "artifact_projection_evidence",
            "key": key,
            "names": [name],
            "fields": ["_artifacts"],
            "include_all_fields": False,
        },
    )
    if result is None:
        return None
    (evidence,) = result
    return evidence


def _publication_progress(api, owner_url, key, name):
    """Report counts and closed status tags without source text or request logs."""
    server = api._server
    if isinstance(server, SplitAuthServer):
        paths = (server._server.data_log_path,)
    else:
        paths = getattr(server, "data_log_paths", ())
    report = {
        "worker_errors": [_worker_error_counts(path) for path in paths if path.exists()]
    }
    try:
        evidence = _artifact_projection_evidence(owner_url, key, name)
    except (requests.RequestException, AssertionError, ValueError) as exc:
        return {**report, "owner": type(exc).__name__}
    if not isinstance(evidence, dict):
        return {**report, "owner": "unavailable"}
    bound = evidence.get("bound")
    if not isinstance(bound, dict):
        return {**report, "owner": "absent" if "absent" in evidence else "unavailable"}
    try:
        manifest = json.loads(bound["manifest"])
        return {
            **report,
            "owner": "bound",
            "inputs": len(manifest.get("inputs", [])),
            "queries": len(manifest.get("queries", [])),
            "complete": sum(
                query.get("complete") is True for query in manifest.get("queries", [])
            ),
        }
    except (AttributeError, ValueError, KeyError, TypeError):
        return {**report, "owner": "invalid_manifest"}


def test_publication_progress_exposes_only_closed_status_and_counts(monkeypatch):
    private = "private-input"
    api = type("API", (), {"_server": object()})()
    bound = {
        "manifest": json.dumps(
            {
                "inputs": [private],
                "queries": [{"complete": True, "source": private}, {"complete": False}],
            }
        )
    }
    evidence = {"bound": bound, "secret": private}
    monkeypatch.setitem(globals(), "_artifact_projection_evidence", lambda *_: evidence)

    def observe():
        return _publication_progress(api, private, private, private)

    assert observe() == {
        "worker_errors": [],
        "owner": "bound",
        "inputs": 1,
        "queries": 2,
        "complete": 1,
    }
    bound["manifest"] = private
    assert observe() == {"worker_errors": [], "owner": "invalid_manifest"}
    evidence.clear()
    assert observe() == {"worker_errors": [], "owner": "unavailable"}


def _artifact_publication_manifest(owner_url: str, key: str, name: str) -> dict | None:
    evidence = _artifact_projection_evidence(owner_url, key, name)
    if not isinstance(evidence, dict) or "bound" not in evidence:
        return None
    return json.loads(evidence["bound"]["manifest"])


def _artifact_identity(key, artifact):
    return ":".join(
        base64.urlsafe_b64encode(part.encode()).rstrip(b"=").decode()
        for part in (key, artifact)
    )


def _assert_artifact_highlight(result, key, artifact, expected):
    identity = _artifact_identity(key, artifact)
    (hit,) = result["responses"][0]["hits"]["hits"]
    assert hit["_id"] == f"af1:asset:{identity}", hit
    assert any(
        expected in fragment["text"].lower()
        for fragment in hit["_highlights"]["statement"]
    ), hit


@pytest.mark.e2e_resource("antfly_process")
@_replicated_artifact_backends
def test_context_asset_point_projection_requires_source_access(
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811 - imported pytest fixtures
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    _ProjectionTable(api, "proof_sources", NUM_SHARDS, populated=False)
    outputs = _ProjectionTable(api, "proof_outputs", NUM_SHARDS, populated=False)
    api.batch_write(
        "proof_sources",
        {"inserts": {"source:1": {"org": "one", "title": "Protected source"}}},
    )
    api.put(
        "/tables/proof_outputs/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "related": {
                    "query": {
                        "table": "proof_sources",
                        "filter_query": {"field": "org", "term": {"$source": "/org"}},
                    },
                    "fields": ["title"],
                    "max_documents": 10,
                }
            },
        ),
    )
    outputs.create_index(
        "brief_search",
        {"type": "full_text", "sources": [{"artifact": "brief", "field": "statement"}]},
    )
    _create_user(api, "proof_output_reader", [("proof_outputs", "read")])
    _create_user(
        api,
        "proof_source_reader",
        [("proof_outputs", "read"), ("proof_sources", "read")],
    )
    api.batch_write(
        "proof_outputs",
        {
            "inserts": {"out:1": {"org": "one", "body": "public document"}},
            "sync_level": "enrichments",
        },
    )
    path = "/tables/proof_outputs/documents/out%3A1?fields=body,_artifacts"
    output_id = api.get("/tables/proof_outputs")["table_id"]
    # Exercise the new publication triggered by a source update.
    api.batch_write(
        "proof_sources",
        {"inserts": {"source:1": {"org": "one", "title": "Updated protected source"}}},
    )
    _as(api, "proof_source_reader", "proof_source_reader")

    def verified():
        asset = api.get(path).get("_artifacts", {}).get("brief")
        return asset if asset and "Updated protected source" in str(asset) else None

    assert _wait_until(verified, timeout=60), _publication_progress(
        api, _artifact_owner_url(api, output_id, "out:1"), "out:1", "brief"
    )
    partial_path = path + ".brief.value"
    partial = api.get(partial_path)
    assert "Updated protected source" in str(partial["_artifacts"]["brief"]["value"])

    query_path = "/tables/proof_outputs/query"
    search = {
        "full_text_index": "brief_search",
        "full_text_search": {"field": "statement", "match": "updated"},
        "highlight": {"fields": ["statement"]},
        "limit": 10,
    }

    def search_allowed():
        response = api.request_raw("POST", query_path, json=search)
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        return response.json() if "out:1" in response.text else None

    allowed = _wait_until(search_allowed, timeout=60)
    assert allowed is not None
    _assert_artifact_highlight(allowed, "out:1", "brief", "protected source")
    counted = {**search, "count": True, "limit": 0}
    result = api.post(query_path, counted)
    assert result["responses"][0]["hits"]["total"]["value"] == 1, result

    def verify_search_denied():
        for query in (search, counted):
            response = api.request_raw("POST", query_path, json=query)
            assert response.status_code == 403, (query, response.text)
            assert "protected source" not in response.text.lower()
            assert "_highlights" not in response.text

    _as(api, "proof_output_reader", "proof_output_reader")
    verify_search_denied()
    ordinary = api.post(
        query_path,
        {
            "full_text_index": "full_text_index_v0",
            "full_text_search": {"field": "body", "match": "public"},
            "limit": 10,
        },
    )
    assert "out:1" in str(ordinary), ordinary
    for target in (path, partial_path):
        hidden = api.get(target)
        assert hidden["body"] == "public document", hidden
        assert "brief" not in hidden.get("_artifacts", {}), hidden

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(
        "/auth/v1/users/proof_source_reader/row-filters/proof_sources",
        {"term": {"org": "other"}},
    )
    _as(api, "proof_source_reader", "proof_source_reader")
    verify_search_denied()
    filtered = api.get(path)
    assert filtered["body"] == "public document", filtered
    assert "brief" not in filtered.get("_artifacts", {}), filtered

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    source_id = api.get("/tables/proof_sources")["table_id"]
    audience_url = _artifact_owner_url(api, output_id, "out:1")

    def original_audience_recorded():
        evidence = requests.get(
            audience_url,
            headers=internal_service_headers(),
            params={
                "read_consistency": "read_index",
                "_relational_topology": json.dumps(
                    {
                        "mode": "context_read",
                        "context": {
                            "op": "artifact_publication_audience",
                            "key": "",
                            "names": ["brief"],
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            timeout=5,
        )
        if evidence.status_code == 503:
            return None
        assert evidence.status_code == 200, evidence.text
        # Publication evidence includes the coverage tag. Capture separately
        # exposes the inherited source identities without that tag.
        audience = evidence.json()
        assert isinstance(audience, list)
        return f"covered:v1:srv:{source_id}" in audience

    assert _wait_until(original_audience_recorded, timeout=60, interval=1)
    capture_params = _artifact_capture_params("out:1", "brief")
    unauthenticated = requests.get(audience_url, params=capture_params, timeout=5)
    assert unauthenticated.status_code == 401, unauthenticated.text
    capture = requests.get(
        audience_url,
        headers=internal_service_headers(),
        params=capture_params,
        timeout=5,
    )
    assert capture.status_code == 200, capture.text
    captured = capture.json()
    assert captured["complete"], captured
    assert captured["inherited_source_table_ids"] == [f"srv:{source_id}"], captured
    assert json.loads(captured["values_json"])["brief"] is not None, captured

    consumers = _ProjectionTable(api, "proof_consumers", 1, populated=False)
    api.put(
        "/tables/proof_consumers/artifacts/digest/enrichment",
        _enrichment(
            echo_generator,
            {
                "brief": {
                    "document": {"table": "proof_outputs", "key_from": "/upstream"},
                    "fields": ["_artifacts.brief"],
                }
            },
        ),
    )
    consumers.create_index(
        "digest_search",
        {
            "type": "full_text",
            "sources": [{"artifact": "digest", "field": "statement"}],
        },
    )
    consumer_id = api.get("/tables/proof_consumers")["table_id"]
    consumer_url = _artifact_owner_url(api, consumer_id, "consumer:1")
    consumer_params = _artifact_capture_params("consumer:1", "digest")

    def consumed(marker):
        response = requests.get(
            consumer_url,
            headers=internal_service_headers(),
            params=consumer_params,
            timeout=5,
        )
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        observation = response.json()
        return observation if marker in observation["values_json"] else None

    # The first consumer publication must already carry its dependency.
    marker = "consumer publication 1"
    api.batch_write(
        "proof_consumers",
        {"inserts": {"consumer:1": {"body": marker, "upstream": "out:1"}}},
    )
    downstream = _wait_until(lambda: consumed(marker), timeout=30)
    assert downstream and downstream["complete"], downstream
    manifest = _artifact_row_manifest(consumer_url, "consumer:1", "digest")
    assert manifest is not None
    assert [item["key"] for item in manifest["inputs"] if "row_digest" in item] == [
        "out:1"
    ], manifest
    public_deps = api.get(
        "/tables/proof_consumers/documents/consumer%3A1/artifacts/digest/dependencies"
    )
    assert all(
        "row_digest" not in item
        for version in public_deps["versions"]
        for item in version["inputs"]
    )
    assert set(downstream["inherited_source_table_ids"]) == {
        f"srv:{output_id}",
        f"srv:{source_id}",
    }, downstream
    _create_user(
        api,
        "proof_downstream_reader",
        [("proof_outputs", "read"), ("proof_consumers", "read")],
    )
    public_path = (
        "/tables/proof_consumers/documents/consumer%3A1?fields=body,_artifacts"
    )
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    assert "digest" in api.get(public_path).get("_artifacts", {})
    downstream_query = "/tables/proof_consumers/query"
    downstream_search = {
        "full_text_index": "digest_search",
        "full_text_search": {"field": "statement", "match": "publication"},
        "highlight": {"fields": ["statement"]},
        "limit": 10,
    }

    def downstream_index_ready():
        response = api.request_raw("POST", downstream_query, json=downstream_search)
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        return response.json() if "consumer:1" in response.text else None

    downstream_hits = _wait_until(downstream_index_ready, timeout=30)
    assert downstream_hits is not None
    _assert_artifact_highlight(downstream_hits, "consumer:1", "digest", "publication")
    _as(api, "proof_downstream_reader", "proof_downstream_reader")
    downstream_public = api.get(public_path)
    assert downstream_public["body"] == marker
    assert "digest" not in downstream_public.get("_artifacts", {}), downstream_public
    for query in (downstream_search, {**downstream_search, "count": True, "limit": 0}):
        response = api.request_raw("POST", downstream_query, json=query)
        assert response.status_code == 403, response.text
        assert "_highlights" not in response.text
        assert "consumer publication" not in response.text.lower()
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)

    _ProjectionTable(api, "proof_replacement", NUM_SHARDS, populated=False)
    api.batch_write(
        "proof_replacement",
        {"inserts": {"replacement:1": {"org": "one", "title": "replacement text"}}},
    )
    _create_user(
        api,
        "proof_replacement_reader",
        [("proof_outputs", "read"), ("proof_replacement", "read")],
    )
    # A live index pins its producer recipe. Retire the old index before
    # changing the source, then build a new consumer of the same artifact.
    api.delete("/tables/proof_outputs/indexes/brief_search")
    api.put(
        "/tables/proof_outputs/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "related": {
                    "query": {
                        "table": "proof_replacement",
                        "filter_query": {"field": "org", "term": {"$source": "/org"}},
                    },
                    "fields": ["title"],
                    "max_documents": 10,
                }
            },
        ),
    )
    outputs.create_index(
        "replacement_search",
        {"type": "full_text", "sources": [{"artifact": "brief", "field": "statement"}]},
    )
    replacement_search = {
        **search,
        "full_text_index": "replacement_search",
        "full_text_search": {"field": "statement", "match": "replacement"},
    }

    def replacement_visible():
        response = api.request_raw("POST", query_path, json=replacement_search)
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        return response.json() if "out:1" in response.text else None

    assert _wait_until(replacement_visible, timeout=60)
    _as(api, "proof_replacement_reader", "proof_replacement_reader")
    replacement = api.get(path).get("_artifacts", {}).get("brief")
    assert replacement and "replacement text" in str(replacement), replacement
    for query in (
        replacement_search,
        {**replacement_search, "count": True, "limit": 0},
    ):
        response = api.request_raw("POST", query_path, json=query)
        assert response.status_code == 403, response.text

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    reports = _ProjectionTable(api, "proof_reports", NUM_SHARDS, populated=False)
    api.put(
        "/tables/proof_reports/artifacts/digest/enrichment",
        _enrichment(
            echo_generator,
            {
                "outputs": {
                    "query": {
                        "table": "proof_outputs",
                        "filter_query": {"field": "org", "term": {"$source": "/org"}},
                    },
                    "fields": ["_artifacts.brief"],
                    "max_documents": 10,
                }
            },
        ),
    )
    reports.create_index(
        "digest_search",
        {
            "type": "full_text",
            "sources": [{"artifact": "digest", "field": "statement"}],
        },
    )
    api.batch_write(
        "proof_reports",
        {
            "inserts": {"report:1": {"org": "one", "body": "public report"}},
            "sync_level": "enrichments",
        },
    )
    report_query_path = "/tables/proof_reports/query"
    report_search = {
        **search,
        "full_text_index": "digest_search",
        "full_text_search": {"field": "statement", "match": "report"},
    }

    def report_visible():
        response = api.request_raw("POST", report_query_path, json=report_search)
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        return response.json() if "report:1" in response.text else None

    assert _wait_until(report_visible, timeout=60)
    current_report_grants = [
        (name, "read")
        for name in ("proof_reports", "proof_outputs", "proof_replacement")
    ]
    _create_user(api, "proof_report_reader", current_report_grants)
    _create_user(
        api,
        "proof_report_history_reader",
        [*current_report_grants, ("proof_sources", "read")],
    )
    _as(api, "proof_report_reader", "proof_report_reader")
    for query in (report_search, {**report_search, "count": True, "limit": 0}):
        response = api.request_raw("POST", report_query_path, json=query)
        assert response.status_code == 403, response.text
    report_path = (
        "/tables/proof_reports/documents/report%3A1?fields=body,_artifacts.digest"
    )
    dependencies_path = (
        "/tables/proof_reports/documents/report%3A1/artifacts/digest/dependencies"
    )
    report = api.get(report_path)
    assert report["body"] == "public report", report
    assert "digest" not in report.get("_artifacts", {}), report
    for query in ("", "?freshness=require_current&wait_timeout_ms=0"):
        response = api.request_raw("GET", dependencies_path + query)
        assert response.status_code == 403, response.text
        assert "versions" not in response.text
    _as(api, "proof_report_history_reader", "proof_report_history_reader")
    assert _wait_until(report_visible, timeout=60)
    report = api.get(report_path)
    assert "digest" in report.get("_artifacts", {}), report
    assert api.get(dependencies_path)["versions"]
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(
        "/auth/v1/users/proof_report_history_reader/row-filters/proof_sources",
        {"term": {"org": "one"}},
    )
    _as(api, "proof_report_history_reader", "proof_report_history_reader")
    report = api.get(report_path)
    assert report["body"] == "public report", report
    assert "digest" not in report.get("_artifacts", {}), report
    response = api.request_raw("GET", dependencies_path)
    assert response.status_code == 404, response.text
    assert "versions" not in response.text


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "source_kind", ["document", "graph", "query", "ordered", "truncated"]
)
@_replicated_artifact_backends
def test_artifact_row_filter_checks_bound_source_image(
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811 - imported pytest fixture
    source_kind,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("row_sources", {"num_shards": 1})
    api.create_table("row_outputs", {"num_shards": 1})
    api.create_table("row_other_sources", {"num_shards": 1})
    source = {
        "org": "one",
        "visibility": "public",
        "title": "source title",
        "layout": "first",
        "id": "source:1",
    }
    ordered = source_kind in ("ordered", "truncated")
    exhaustive = source_kind not in ("graph", "truncated")
    if source_kind == "graph":
        create_index_with_retry(
            api,
            "row_sources",
            "links",
            {"type": "graph", "edge_types": [{"name": "cites", "field": "links"}]},
        )
        api.batch_write(
            "row_sources",
            {
                "inserts": {
                    "start:1": {"id": "start:1", "links": ["source:1"]},
                    "source:1": source,
                },
                "sync_level": "full_index",
            },
        )
        binding = {
            "query": {
                "table": "row_sources",
                "graph_queries": {
                    "walk": {
                        "index": "links",
                        "traverse": {
                            "start": {"keys": [{"$source": "/source"}]},
                            "edge_types": ["cites"],
                            "max_depth": 1,
                        },
                    }
                },
            },
            "fields": ["title"],
        }
        source_reference = "start:1"
    elif source_kind == "query" or ordered:
        source["priority"] = 1
        api.batch_write(
            "row_sources",
            {
                "inserts": {
                    "source:1": source,
                    "source:2": {
                        **source,
                        "id": "source:2",
                        "title": "second match",
                        "priority": 2,
                        "visibility": "restricted",
                    },
                }
            },
        )
        binding = {
            "query": {
                "table": "row_sources",
                "filter_query": {"field": "org", "term": {"$source": "/source"}},
            },
            "fields": ["title"],
        }
        if ordered:
            binding["query"]["order_by"] = {"field": "priority", "order": "desc"}
            binding["max_documents"] = 2
            if source_kind == "truncated":
                # The same two winners now omit one lower-priority match.
                api.batch_write(
                    "row_sources",
                    {
                        "inserts": {
                            "source:3": {
                                **source,
                                "id": "source:3",
                                "priority": 0,
                                "title": "omitted-source-title-444",
                            }
                        }
                    },
                )
        source_reference = "one"
    else:
        api.batch_write("row_sources", {"inserts": {"source:1": source}})
        binding = {
            "document": {"table": "row_sources", "key_from": "/source"},
            "fields": ["title"],
        }
        source_reference = "source:1"
    api.batch_write(
        "row_other_sources", {"inserts": {"other:1": {"title": "other source"}}}
    )
    api.put(
        "/tables/row_outputs/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": binding,
                "other": {
                    "document": {"table": "row_other_sources", "key_from": "/other"},
                    "fields": ["title"],
                },
            },
        ),
    )
    output_id = api.get("/tables/row_outputs")["table_id"]
    owner_url = _artifact_owner_url(api, output_id, "out:1")
    base = "/tables/row_outputs/documents/out%3A1"
    path = base + "?fields=body,_artifacts"
    report_path = base + "/artifacts/brief/dependencies"
    _create_user(
        api,
        "row_reader",
        [
            (table, "read")
            for table in ("row_sources", "row_outputs", "row_other_sources")
        ],
    )
    _create_user(
        api, "row_impact_reader", [("row_sources", "read"), ("row_outputs", "read")]
    )
    api.put(
        "/auth/v1/users/row_reader/row-filters/row_sources",
        {"term": {"org": "one"}},
    )

    def publish(marker):
        key = "out:1"
        api.batch_write(
            "row_outputs",
            {
                "inserts": {
                    key: {
                        "body": marker,
                        "source": source_reference,
                        "other": "other:1",
                    }
                },
                "sync_level": "enrichments",
            },
        )

        def accepted():
            statement = _statement(api, "row_outputs", key, "brief")
            return statement if statement and marker in statement else None

        assert _wait_until(accepted, timeout=30), _publication_progress(
            api, owner_url, key, "brief"
        )
        manifest = _artifact_row_manifest(owner_url, key, "brief")
        if manifest and any(
            row["key"] == "source:1" and row.get("row_digest")
            for row in manifest["inputs"]
        ):
            return manifest
        return None

    original = publish("row publication")
    assert original is not None
    assert len(original["inputs"]) == (3 if source_kind == "query" or ordered else 2)
    if ordered:
        assert [
            r["key"] for r in original["inputs"] if r["key"].startswith("source:")
        ] == ["source:2", "source:1"]
        assert original["queries"][0]["complete"] is exhaustive
    first_input = next(item for item in original["inputs"] if item["key"] == "source:1")
    assert first_input["row_digest"].startswith("sha256:")
    private_params = {
        "read_consistency": "read_index",
        "_relational_topology": json.dumps(
            {
                "mode": "context_read",
                "context": {
                    "op": "artifact_dependency_evidence",
                    "key": "out:1",
                    "names": ["brief"],
                },
            },
            separators=(",", ":"),
        ),
    }
    unsigned = requests.get(owner_url, params=private_params, timeout=5)
    assert unsigned.status_code == 401, unsigned.text
    internal = requests.get(
        owner_url, headers=internal_service_headers(), params=private_params, timeout=5
    )
    assert internal.status_code == 200, internal.text
    assert internal.json()["has_row_evidence"]
    assert internal.json()["report"]["versions"][0] == original

    def capture_params(op, key="out:1"):
        return {
            "read_consistency": "read_index",
            "_relational_topology": json.dumps(
                {
                    "mode": "context_read",
                    "context": {"op": op, "key": key, "names": ["brief"]},
                },
                separators=(",", ":"),
            ),
        }

    capture_op = "artifact_input_row_evidence"
    params = capture_params(capture_op)
    unsigned_rows = requests.get(owner_url, params=params, timeout=5)
    assert unsigned_rows.status_code == 401, unsigned_rows.text
    headers = internal_service_headers()
    row_response = requests.get(owner_url, headers=headers, params=params, timeout=5)
    assert row_response.status_code == 200, row_response.text
    captured = row_response.json()
    assert captured["capture"]["complete"]
    if exhaustive:
        assert captured["rows"] is not None, captured
        assert {
            (row["table_id"], row["key"]): row["row_digest"] for row in captured["rows"]
        } == {
            (item["table_id"], item["key"]): item["row_digest"]
            for item in original["inputs"]
        }
    else:
        # Graph and truncated inputs cannot prove complete membership.
        assert captured["rows"] is None
    ordinary = requests.get(
        owner_url, headers=headers, params=capture_params("artifact_inputs"), timeout=5
    )
    assert ordinary.status_code == 200, ordinary.text
    assert ordinary.json() == captured["capture"]
    missing = requests.get(
        owner_url,
        headers=headers,
        params=capture_params(capture_op, "out:missing"),
        timeout=5,
    )
    assert missing.status_code == 200, missing.text
    assert missing.json()["rows"] is None

    impact_path = "/tables/row_sources/dependencies/impact"
    _as(api, "row_impact_reader", "row_impact_reader")
    hidden_impact = api.post(impact_path, {"key": "source:1"})
    assert not hidden_impact["dependents"]
    assert not hidden_impact["complete"]
    assert "other:1" not in json.dumps(hidden_impact)
    expects_scoped_access = exhaustive
    _as(api, "row_reader", "row_reader")
    impact = api.post(impact_path, {"key": "source:1"})
    matching_impact = any(
        row["key"] == "out:1" and row["artifact"] == "brief"
        for row in impact["dependents"]
    )
    assert matching_impact == expects_scoped_access, impact
    if not expects_scoped_access:
        assert not impact["complete"], impact
    assert "evidence_ref" not in json.dumps(impact)
    assert "row_digest" not in json.dumps(impact)
    visible = api.get(path)
    assert ("brief" in visible.get("_artifacts", {})) == expects_scoped_access, visible
    for path_suffix in ("", "?freshness=require_current&wait_timeout_ms=0"):
        response = api.request_raw("GET", report_path + path_suffix)
        if not expects_scoped_access:
            assert response.status_code == 404, response.text
            continue
        assert response.status_code in (200, 409), response.text
        assert "row_digest" not in response.text
        report = response.json()
        if response.status_code == 409:
            report = report["dependencies"]
        assert report["versions"]
        assert report["versions"][0]["format"] in (1, 2)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)

    def replace_source(layout):
        payload = {"inserts": {"source:1": {**source, "layout": layout}}}
        if isinstance(api, _ReplicatedArtifactApi):
            # Fence the replicated source projection before testing the
            # first authorized read of the still-bound output.
            payload["sync_level"] = "full_index"
        api.batch_write("row_sources", payload)
        if isinstance(api, _ReplicatedArtifactApi):
            current = api.get(
                "/tables/row_sources/documents/source%3A1?read_consistency=read_index"
            )
            assert current["layout"] == layout

    replace_source("second")
    assert _artifact_row_manifest(owner_url, "out:1", "brief") == original
    _as(api, "row_reader", "row_reader")
    withheld = api.get(path)
    assert withheld["body"] == visible["body"]
    assert "brief" not in withheld.get("_artifacts", {}), withheld
    for path_suffix in ("", "?freshness=require_current&wait_timeout_ms=0"):
        response = api.request_raw("GET", report_path + path_suffix)
        assert response.status_code == 404, response.text
        assert "source:1" not in response.text
        assert "row_digest" not in response.text

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    refreshed = publish("rebound publication")
    assert refreshed is not None
    refreshed_input = next(
        item for item in refreshed["inputs"] if item["key"] == "source:1"
    )
    assert refreshed_input["revision"] == first_input["revision"]
    assert refreshed_input["row_digest"] != first_input["row_digest"]
    _as(api, "row_reader", "row_reader")
    rebound = api.get(path)
    assert ("brief" in rebound.get("_artifacts", {})) == expects_scoped_access, rebound
    historical = api.request_raw("GET", report_path)
    assert historical.status_code == 404, historical.text
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    report = api.get(report_path)
    assert len(report["versions"]) >= 2
    assert "row_digest" not in json.dumps(report)

    api.create_table("row_descendants", {"num_shards": 1})
    api.put(
        "/tables/row_descendants/artifacts/digest/enrichment",
        _enrichment(
            echo_generator,
            {
                "upstream": {
                    "document": {"table": "row_outputs", "key_from": "/upstream"},
                    "fields": ["_artifacts.brief"],
                }
            },
        ),
    )
    descendant_id = api.get("/tables/row_descendants")["table_id"]
    descendant_owner = _artifact_owner_url(api, descendant_id, "descendant:1")

    def publish_descendant(key, body):
        api.batch_write(
            "row_descendants",
            {
                "inserts": {key: {"body": body, "upstream": "out:1"}},
                "sync_level": "enrichments",
            },
        )
        assert _wait_until(
            lambda: body in (_statement(api, "row_descendants", key, "digest") or ""),
            timeout=15,
        ), api._server.debug_logs()
        return _artifact_row_manifest(descendant_owner, key, "digest")

    if not exhaustive:
        descendant = publish_descendant("descendant:1", "graph descendant")
        assert descendant is None or not descendant.get("inherited_rows"), descendant
        base = "/tables/row_descendants/documents/descendant%3A1"
        projection = base + "?fields=body,_artifacts"
        dependency_report = base + "/artifacts/digest/dependencies"
        _create_user(
            api,
            "graph_downstream_reader",
            [
                (table, "read")
                for table in (
                    "row_sources",
                    "row_other_sources",
                    "row_outputs",
                    "row_descendants",
                )
            ],
        )
        api.put(
            "/auth/v1/users/graph_downstream_reader/row-filters/row_sources",
            {"term": {"org": "one"}},
        )
        for restart in (False, True):
            if restart:
                _restart_artifact_cluster(api)
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
            assert _wait_until(
                lambda: (
                    "graph descendant"
                    in (
                        _statement(api, "row_descendants", "descendant:1", "digest")
                        or ""
                    )
                ),
                timeout=30,
            ), api._server.debug_logs()
            assert api.get(dependency_report)["versions"]
            assert "brief" in api.get(path)["_artifacts"]
            _as(api, "graph_downstream_reader", "graph_downstream_reader")
            visible = api.get(projection)
            assert visible["body"] == "graph descendant"
            assert "digest" not in visible.get("_artifacts", {})
            assert api.request_raw("GET", dependency_report).status_code == 404
            original_visible = api.get(path)
            assert original_visible["body"] == "rebound publication"
            assert "brief" not in original_visible.get("_artifacts", {})
            assert api.request_raw("GET", report_path).status_code == 404
        return

    descendant = publish_descendant("descendant:1", "scoped descendant")
    assert descendant and descendant["format"] == 4, descendant
    assert {
        (item["table_id"], item["key"]): item["row_digest"]
        for item in descendant["inherited_rows"]
    } == {
        (item["table_id"], item["key"]): item["row_digest"]
        for item in refreshed["inputs"]
    }
    descendant_path = "/tables/row_descendants/documents/descendant%3A1"
    descendant_report_path = descendant_path + "/artifacts/digest/dependencies"
    descendant_projection = descendant_path + "?fields=body,_artifacts"
    descendant_impact = "/tables/row_outputs/dependencies/impact"

    _create_user(
        api,
        "row_downstream_reader",
        [
            (table, "read")
            for table in (
                "row_sources",
                "row_other_sources",
                "row_outputs",
                "row_descendants",
            )
        ],
    )
    _create_user(
        api,
        "row_downstream_without_origin",
        [
            (table, "read")
            for table in ("row_other_sources", "row_outputs", "row_descendants")
        ],
    )
    api.put(
        "/auth/v1/users/row_downstream_reader/row-filters/row_sources",
        {"term": {"org": "one"}},
    )

    _as(api, "row_downstream_reader", "row_downstream_reader")
    visible_descendant = api.get(descendant_projection)
    assert "digest" in visible_descendant["_artifacts"]
    public_descendant = json.dumps(api.get(descendant_report_path))
    assert "inherited_rows" not in public_descendant
    assert "row_digest" not in public_descendant
    assert any(
        row["key"] == "descendant:1" and row["artifact"] == "digest"
        for row in api.post(descendant_impact, {"key": "out:1"})["dependents"]
    )

    _as(api, "row_downstream_without_origin", "row_downstream_without_origin")
    assert "digest" not in api.get(descendant_projection).get("_artifacts", {})
    missing_grant = api.request_raw("GET", descendant_report_path)
    assert missing_grant.status_code in (403, 404), missing_grant.text

    if source_kind in ("ordered", "query"):
        _restart_artifact_cluster(api)
        _as(api, "row_downstream_reader", "row_downstream_reader")

        def reopened_descendant_visible():
            response = api.request_raw("GET", descendant_projection)
            return response.status_code == 200 and "digest" in response.json().get(
                "_artifacts", {}
            )

        assert _wait_until(reopened_descendant_visible, timeout=30), (
            api._server.debug_logs()
        )
        filter_path = "/auth/v1/users/row_downstream_reader/row-filters/row_sources"
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        api.put(filter_path, {"term": {"visibility": "public"}})
        _as(api, "row_downstream_reader", "row_downstream_reader")
        assert "digest" not in api.get(descendant_projection).get("_artifacts", {})
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        api.put(filter_path, {"term": {"org": "one"}})

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    replace_source("third")
    assert (
        _artifact_row_manifest(descendant_owner, "descendant:1", "digest") == descendant
    )
    _as(api, "row_downstream_reader", "row_downstream_reader")
    stale_descendant = api.get(descendant_projection)
    assert stale_descendant["body"] == visible_descendant["body"]
    assert "digest" not in stale_descendant.get("_artifacts", {})
    stale_report = api.request_raw("GET", descendant_report_path)
    assert stale_report.status_code == 404, stale_report.text
    stale_impact = api.post(descendant_impact, {"key": "out:1"})
    assert not stale_impact["complete"]
    assert all(row["key"] != "descendant:1" for row in stale_impact["dependents"])


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    ("derived_artifact_auth_api", "predicate"),
    [("directory", "none"), ("encrypted-volume", "none")]
    + [
        (backend, predicate)
        for predicate in (
            "none",
            "term",
            "boolean",
            "unproven",
            "multiple",
            "partial",
            "document",
            "live",
            "generated_hit",
            "generated_document",
            "graph",
            "generated_index",
            "generated_live",
            "generated_graph",
        )
        for backend in ("encrypted-raft", "encrypted-quepaxa")
    ],
    indirect=["derived_artifact_auth_api"],
)
def test_ranked_snapshot_descendant_requires_unfiltered_source_access(
    derived_artifact_auth_api: AuthApi,
    predicate: str,
    echo_generator,  # noqa: F811 - imported pytest fixtures
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)

    def create_ranked_table(name, index, field):
        definition = {"type": "full_text", "field": field}
        if isinstance(api, _ReplicatedArtifactApi):
            # An uncertain create can only be reconciled against observable
            # table options. Admit the physical index separately.
            _ProjectionTable(api, name, 1, False).create_index(index, definition)
        else:
            api.create_table(name, {"num_shards": 1, "indexes": {index: definition}})

    create_ranked_table("ranked_inputs", "titles", "title")
    api.create_table("ranked_outputs", {"num_shards": 1})
    create_ranked_table("ranked_descendants", "public_search", "statement")
    mixed = predicate in ("document", "live")
    generated_index = predicate in (
        "generated_index",
        "generated_live",
        "generated_graph",
    )
    generated = generated_index or predicate in ("generated_hit", "generated_document")
    graph = predicate == "graph"
    uses_graph = graph or predicate == "generated_graph"
    multiple = generated or mixed or graph or predicate in ("multiple", "partial")
    if multiple:
        create_ranked_table("ranked_articles", "titles", "title")
        articles = {
            "article": {
                "org": "one",
                "org-id": "one",
                "title": "moon reference article",
            }
        }
        if uses_graph:
            create_index_with_retry(
                api,
                "ranked_articles",
                "links",
                {"type": "graph", "edge_types": [{"name": "cites"}]},
            )
            for start, target in (("start", "middle"), ("middle", "article")):
                articles[start] = {
                    "org": "two" if start == "middle" else "one",
                    "_edges": {"links": {"cites": [{"target": target}]}},
                }
        api.batch_write(
            "ranked_articles",
            {"inserts": articles, "sync_level": "full_index"},
        )
    graph_source = {
        "query": {
            "table": "ranked_articles",
            "graph_queries": {
                "walk": {
                    "index": "links",
                    "traverse": {
                        "start": {"keys": [{"$source": "/start"}]},
                        "edge_types": ["cites"],
                        "max_depth": 2,
                    },
                }
            },
        },
        "fields": ["title"],
    }
    live_source = {
        "query": {
            "table": "ranked_articles",
            "filter_query": {"field": "org", "term": {"$source": "/org"}},
        },
        "fields": ["title"],
    }
    if generated:
        reference = {
            "document": {"table": "ranked_articles", "key_from": "/article"},
            "fields": ["title"],
        }
        if predicate == "generated_graph":
            reference = graph_source
        elif predicate == "generated_live":
            reference = live_source
        api.put(
            "/tables/ranked_inputs/artifacts/note/enrichment",
            _enrichment(echo_generator, {"reference": reference}),
        )
        if generated_index:
            create_index_with_retry(
                api,
                "ranked_inputs",
                "notes",
                {
                    "type": "full_text",
                    "sources": [{"artifact": "note", "field": "statement"}],
                },
            )
    # When filtering, a higher-scoring hit from another organization must
    # be removed before the limit. The reader still needs the whole corpus.
    other_title = (
        "unrelated corpus member" if predicate == "none" else "horizon horizon"
    )
    api.batch_write(
        "ranked_inputs",
        {
            "inserts": {
                "visible": {
                    "org": "one",
                    "org-id": "one",
                    "title": "horizon visible member",
                    **(
                        {
                            "body": "reference source",
                            "article": "article",
                            "start": "start",
                        }
                        if generated
                        else {}
                    ),
                },
                "other": {"org": "two", "org-id": "two", "title": other_title},
            },
            "sync_level": "full_index",
        },
    )
    ranking = {
        "table": "ranked_inputs",
        "full_text_index": "titles",
        "full_text_search": {"field": "title", "match": "horizon"},
        "limit": 1,
    }
    if multiple or predicate == "term":
        ranking["filter_query"] = {"term": {"org": "one"}}
    elif predicate == "boolean":
        ranking["filter_query"] = {
            "conjuncts": [
                {"field": "org", "term": "one"},
                {"term": {"org": "one"}},
            ],
        }
    elif predicate == "unproven":
        ranking["filter_query"] = {"term": {"org-id": "one"}}
    sources = {"ranked": {"query": ranking, "fields": ["title"]}}
    if generated:
        assert _wait_until(
            lambda: (
                "moon reference article"
                in (_statement(api, "ranked_inputs", "visible", "note") or "")
            ),
            timeout=30,
        ), api._server.debug_logs()
        if generated_index:
            ranking.update(
                full_text_index="notes",
                full_text_search={"field": "statement", "match": "moon"},
            )
            del ranking["filter_query"]

            def note_ready():
                response = api.request_raw(
                    "POST",
                    "/tables/ranked_inputs/query",
                    json={k: v for k, v in ranking.items() if k != "table"},
                )
                if response.status_code == 503:
                    return False
                assert response.status_code == 200, response.text
                return response.json()["responses"][0]["hits"]["hits"]

            hits = _wait_until(note_ready, timeout=30)
            assert hits and "moon reference article" in str(hits[0]["_source"]), hits
            sources["ranked"]["fields"] = ["statement"]
        elif predicate == "generated_hit":
            sources["ranked"]["fields"].append("_artifacts.note")
        else:
            sources["details"] = {
                "document": {"table": "ranked_inputs", "key_from": "/details"},
                "fields": ["_artifacts.note"],
            }
    elif graph:
        sources["articles"] = graph_source
    elif multiple:
        second = {
            "table": "ranked_articles",
            "full_text_index": "titles",
            "full_text_search": {"field": "title", "match": "moon"},
            "limit": 1,
        }
        if predicate == "partial":
            second["filter_query"] = {"term": {"org-id": "one"}}
        if predicate == "document":
            sources["articles"] = {
                "document": {"table": "ranked_articles", "key_from": "/article"},
                "fields": ["title"],
            }
        elif predicate == "live":
            sources["articles"] = live_source
        else:
            sources["articles"] = {"query": second, "fields": ["title"]}
    registered = api.put(
        "/tables/ranked_outputs/artifacts/brief/enrichment",
        _enrichment(echo_generator, sources),
    )
    assert registered["context_sources"]["ranked"]["tracking"] == "snapshot"
    api.batch_write(
        "ranked_outputs",
        {
            "inserts": {
                "origin": {
                    "body": "ranked source",
                    "article": "article",
                    "org": "one",
                    "details": "visible",
                    "start": "start",
                }
            },
            "sync_level": "enrichments",
        },
    )
    ranked_marker = (
        "moon reference article" if generated_index else "horizon visible member"
    )
    assert _wait_until(
        lambda: (
            ranked_marker
            in (_statement(api, "ranked_outputs", "origin", "brief") or "")
        ),
        timeout=30,
    ), api._server.debug_logs()
    api.put(
        "/tables/ranked_descendants/artifacts/digest/enrichment",
        _enrichment(
            echo_generator,
            {
                "upstream": {
                    "document": {"table": "ranked_outputs", "key_from": "/upstream"},
                    "fields": ["_artifacts.brief"],
                }
            },
        ),
    )
    create_index_with_retry(
        api,
        "ranked_descendants",
        "digest_search",
        {
            "type": "full_text",
            "sources": [{"artifact": "digest", "field": "statement"}],
        },
    )
    api.batch_write(
        "ranked_descendants",
        {
            "inserts": {
                "leaf": {
                    "body": "public descendant",
                    "statement": "ordinary descendant",
                    "upstream": "origin",
                }
            },
            "sync_level": "enrichments",
        },
    )
    reader = "ranked_descendant_reader"
    unfiltered = "ranked_unfiltered_reader"
    grants = [
        (table, "read")
        for table in ("ranked_inputs", "ranked_outputs", "ranked_descendants")
    ]
    if multiple:
        missing = "ranked_missing_reader"
        _create_user(api, missing, grants)
        grants = [*grants, ("ranked_articles", "read")]
    _create_user(api, reader, grants)
    _create_user(api, unfiltered, grants)
    api.put(
        f"/auth/v1/users/{reader}/row-filters/ranked_inputs",
        {"term": {"org": "one"}},
    )
    base = "/tables/ranked_descendants/documents/leaf"
    origin = "/tables/ranked_outputs/documents/origin"
    origin_report = origin + "/artifacts/brief/dependencies"
    query_path = "/tables/ranked_descendants/query"
    search = {
        "full_text_index": "digest_search",
        "full_text_search": {"field": "statement", "match": "descendant"},
        "highlight": {"fields": ["statement"]},
        "limit": 1,
    }
    alias_search = {**search, "full_text_index": "live"}

    def ranked_index_ready(query):
        response = api.request_raw("POST", query_path, json=query)
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        result = response.json()
        return result if result["responses"][0]["hits"]["hits"] else None

    def mixed_batch():
        # Both lines use the same table. The public first line cannot
        # authorize the generated index selected by the second line.
        lines = [
            {"table": "ranked_descendants", **search, "full_text_index": index}
            for index in ("public_search", "live")
        ]
        return api.s.post(
            api.url + "/query",
            data="".join(json.dumps(line) + "\n" for line in lines),
            headers={"Content-Type": "application/x-ndjson"},
            timeout=30,
        )

    def assert_ranked_denied():
        batch = mixed_batch()
        assert batch.status_code == 403, batch.text
        assert "_highlights" not in batch.text
        assert "public descendant" not in batch.text.lower()
        for selected in (search, alias_search):
            for query in (selected, {**selected, "count": True, "limit": 0}):
                response = api.request_raw("POST", query_path, json=query)
                assert response.status_code == 403, response.text
                assert "_highlights" not in response.text
                assert "public descendant" not in response.text.lower()

    def assert_ranked_allowed():
        for query in (search, alias_search):
            ranked = _wait_until(
                lambda query=query: ranked_index_ready(query), timeout=30
            )
            assert ranked is not None, (
                query,
                api.request_raw("POST", query_path, json=query).text,
                api._server.debug_logs(),
            )
            _assert_artifact_highlight(ranked, "leaf", "digest", "public descendant")

        batch = mixed_batch()
        assert batch.status_code == 200, batch.text
        public, generated = batch.json()["responses"]
        assert public["hits"]["hits"][0]["_id"] == "leaf"
        _assert_artifact_highlight(
            {"responses": [generated]}, "leaf", "digest", "public descendant"
        )

    swap(api.s, api.url, "ranked_descendants", "public_search", "public-alias")
    _as(api, reader, reader)
    public = _wait_until(lambda: ranked_index_ready(alias_search), timeout=30)
    assert public is not None, api._server.debug_logs()
    assert public["responses"][0]["hits"]["hits"][0]["_id"] == "leaf"
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    swap(
        api.s,
        api.url,
        "ranked_descendants",
        "digest_search",
        "artifact-alias",
        previous="public_search",
    )

    def assert_digest_hidden(expected_status=404):
        visible = api.get(base + "?fields=body,_artifacts")
        assert visible["body"] == "public descendant"
        assert "digest" not in visible.get("_artifacts", {})
        assert (
            api.request_raw("GET", base + "/artifacts/digest/dependencies").status_code
            == expected_status
        )

    # A non-simple filter cannot establish the complete set of ranking inputs.
    # Inherited audiences must then deny even an administrator.
    unproven = predicate in ("unproven", "partial")
    check_unfiltered = assert_ranked_denied if unproven else assert_ranked_allowed
    assert _wait_until(
        lambda: any(
            "public descendant" in prompt
            and ranked_marker in prompt
            and (not multiple or "moon reference article" in prompt)
            for prompt in echo_generator.inputs
        ),
        timeout=30,
    ), api._server.debug_logs()

    def check_origin_access(allowed):
        visible = api.get(origin + "?fields=body,_artifacts")
        assert visible["body"] == "ranked source"
        if allowed:
            assert ranked_marker in str(visible["_artifacts"]["brief"])
            assert api.get(origin_report)["versions"]
        else:
            assert "brief" not in visible.get("_artifacts", {})

    filtered_table = (
        "ranked_articles" if mixed or generated or graph else "ranked_inputs"
    )
    warmed_reader_filter = f"/auth/v1/users/{unfiltered}/row-filters/{filtered_table}"
    for restart in (False, True):
        if restart:
            _restart_artifact_cluster(api)
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        if isinstance(api, _EncryptedArtifactApi):
            corpora = [f"srv:{api.get('/tables/ranked_inputs')['table_id']}"]
            ranked_corpora = corpora.copy()
            if multiple:
                corpora.append(f"srv:{api.get('/tables/ranked_articles')['table_id']}")
                corpora.sort()
            output = f"srv:{api.get('/tables/ranked_outputs')['table_id']}"
            publication = api.get(origin_report)["versions"][-1]
            assert not publication.get("inherited_rows")
            queries = publication["queries"]
            assert len(queries) == (
                2 if predicate in ("multiple", "partial", "live", "graph") else 1
            )
            assert sum(q["complete"] for q in queries) == int(
                predicate in ("live", "graph")
            )
            if mixed or graph:
                assert any(entry["key"] == "article" for entry in publication["inputs"])
            if unproven:
                assert not publication.get("inherited_source_table_ids")
            else:
                assert publication["inherited_source_table_ids"] == (
                    ranked_corpora if mixed else corpora
                )
                descendant = api.get(base + "/artifacts/digest/dependencies")[
                    "versions"
                ][-1]
                assert descendant["inherited_source_table_ids"] == corpora
                assert descendant["inputs"][0]["table_id"] == output
                assert not descendant.get("inherited_rows")
        if unproven:
            assert_ranked_denied()
            assert_digest_hidden()
        else:
            assert _wait_until(
                lambda: (
                    "public descendant"
                    in (_statement(api, "ranked_descendants", "leaf", "digest") or "")
                ),
                timeout=30,
            ), api._server.debug_logs()
            assert api.get(base + "/artifacts/digest/dependencies")["versions"]
        if multiple:
            _as(api, missing, missing)
            assert_ranked_denied()
            # Explicit source grants are checked before returning a report.
            # Without an attested audience the digest itself is withheld.
            assert_digest_hidden(expected_status=404 if unproven else 403)
            if generated_index or graph:
                check_origin_access(False)
            assert api.request_raw("GET", origin_report).status_code == 403
        _as(api, unfiltered, unfiltered)
        if not restart:
            check_unfiltered()
            check_origin_access(True)
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
            # Keep both endpoints readable in the traversal cases.
            hide_article = (mixed or generated) and not uses_graph
            api.put(
                warmed_reader_filter,
                {"term": {"org": "two" if hide_article else "one"}},
            )
            _as(api, unfiltered, unfiltered)
        assert_ranked_denied()
        if mixed or generated or graph:
            if uses_graph:
                # Both endpoints are readable. Only the intermediate node is hidden.
                assert (
                    api.get("/tables/ranked_articles/documents/start")["org"] == "one"
                )
                assert (
                    api.get("/tables/ranked_articles/documents/article")["title"]
                    == "moon reference article"
                )
                assert (
                    api.request_raw(
                        "GET", "/tables/ranked_articles/documents/middle"
                    ).status_code
                    == 404
                )
            check_origin_access(False)
            assert_digest_hidden()
            assert api.request_raw("GET", origin_report).status_code == 404
        _as(api, reader, reader)
        assert_ranked_denied()
        assert (
            api.get("/tables/ranked_inputs/documents/visible")["title"]
            == "horizon visible member"
        )
        assert (
            api.request_raw("GET", "/tables/ranked_inputs/documents/other").status_code
            == 404
        )
        assert_digest_hidden()
        check_origin_access(False)
        assert api.request_raw("GET", origin_report).status_code == 404

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    removed = api.request_raw("DELETE", warmed_reader_filter)
    assert removed.status_code in (200, 204), removed.text
    _as(api, unfiltered, unfiltered)
    check_origin_access(True)
    check_unfiltered()

    if generated_index or graph:
        # Warm a bearer key after recovery, then revoke each input separately.
        # Neither operation changes the reader's grant on either destination.
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        token = api.post(f"/auth/v1/users/{unfiltered}/api-keys", {"name": "inherited"})
        permissions = f"/auth/v1/users/{unfiltered}/permissions"

        def read_as_key(allowed):
            api.s.headers["Authorization"] = f"Bearer {token['encoded']}"
            check_origin_access(allowed)
            if allowed:
                check_unfiltered()
            else:
                assert_ranked_denied()
                assert api.request_raw("GET", origin_report).status_code == 403
                assert_digest_hidden(expected_status=404 if unproven else 403)
            if generated_index:
                query = {k: v for k, v in ranking.items() if k != "table"}
                query["highlight"] = {"fields": ["statement"]}
                result = api.request_raw(
                    "POST", "/tables/ranked_inputs/query", json=query
                )
                if allowed:
                    assert result.status_code == 200, result.text
                    _assert_artifact_highlight(result.json(), "visible", "note", "moon")
                else:
                    assert result.status_code == 403, result.text
                    assert (
                        "_highlights" not in result.text and "moon" not in result.text
                    )

        read_as_key(True)
        for source_table in ("ranked_articles", "ranked_inputs"):
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
            removed = api.request_raw(
                "DELETE", f"{permissions}?resource={source_table}&resourceType=table"
            )
            assert removed.status_code == 204, removed.text
            read_as_key(False)
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
            api.post(
                permissions,
                {"resource": source_table, "resource_type": "table", "type": "read"},
            )
            read_as_key(True)


@pytest.fixture(params=("directory", "encrypted-volume"))
def hierarchy_auth_api(request, monkeypatch):
    if request.param == "directory":
        yield request.getfixturevalue("auth_api")
        return

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("hierarchy-auth") as volume, monkeypatch.context() as env:
        env.setenv("TMPDIR", str(volume))
        server = StandaloneAuthServer(binary, "127.0.0.1", 0, root_parent=volume)
        try:
            _record_mounted_root(request, volume, server.root)
            yield AuthApi(server.api_url, server)
        finally:
            server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_hierarchy_unit_scope_preserves_independent_source_grants(
    hierarchy_auth_api: AuthApi,
    echo_generator,  # noqa: F811
):
    api = hierarchy_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for table in ("unit_inputs", "unit_outputs"):
        api.create_table(table, {"num_shards": 1})
    secret = secrets.token_hex(24)
    api.batch_write("unit_inputs", {"inserts": {"peer": {"title": secret}}})
    api.put(
        "/tables/unit_outputs/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "unit_inputs", "key_from": "/source"},
                    "fields": ["title"],
                }
            },
        ),
    )
    api.put(
        "/tables/unit_outputs/artifacts/pages/enrichment",
        {
            "kind": "asset",
            "field": "url",
            "content_type": "application/json",
            "producer": {
                "type": "document_extraction",
                "config": {
                    "source": {
                        "filename_field": "filename",
                        "content_type_field": "mime_type",
                        "version_field": "version",
                    }
                },
            },
        },
    )
    api.put(
        "/tables/unit_outputs/artifacts/chunks/enrichment",
        {
            "kind": "chunk",
            "field": "text",
            "source_artifact_name": "pages",
            "chunk_size": 512,
            "chunk_overlap": 50,
        },
    )
    create_index_with_retry(
        api,
        "unit_outputs",
        "page_text",
        {"type": "full_text", "field": "text", "artifact_name": "chunks"},
    )
    pdf = (
        Path(__file__).resolve().parents[2]
        / "lib/pdf/testdata/two_page_text_fixture.pdf"
    ).read_bytes()
    api.batch_write(
        "unit_outputs",
        {
            "inserts": {
                "doc": {
                    "source": "peer",
                    "body": "public owner",
                    "filename": "pages.pdf",
                    "mime_type": "application/pdf",
                    "version": "1",
                    "url": "data:application/pdf;base64,"
                    + base64.b64encode(pdf).decode("ascii"),
                }
            },
            "sync_level": "enrichments",
        },
    )
    assert _wait_until(
        lambda: secret in (_statement(api, "unit_outputs", "doc", "brief") or ""),
        timeout=30,
    ), api._server.debug_logs()
    swap(api.s, api.url, "unit_outputs", "page_text", "unit-scope")
    _create_user(api, "page_reader", [("unit_outputs", "read")])
    path = "/tables/unit_outputs/query"

    def browse(**scope):
        return {
            "hierarchy": {
                "children": {
                    "parent": {"level": "source", "id": "doc"},
                    "level": "unit",
                    **scope,
                }
            },
            "fields": ["text"],
            "order_by": [{"field": "_hierarchy.position"}],
            "limit": 2,
        }

    def pages(**scope):
        result = api.post(path, browse(**scope))["responses"][0]["hits"]["hits"]
        assert secret not in json.dumps(result)
        return [(hit["_id"], hit["_source"]["text"]) for hit in result]

    assert _wait_until(lambda: len(pages(artifact="pages")) == 2, timeout=30)
    expected = pages(artifact="pages")

    def check_scoped():
        _as(api, "page_reader", "page_reader")
        for scope in ({}, {"artifact": "brief"}):
            denied = api.request_raw("POST", path, json=browse(**scope))
            assert denied.status_code == 403, denied.text
            assert secret not in denied.text and '"hits"' not in denied.text
        assert pages(artifact="pages") == expected
        assert pages(index_alias="live") == expected

    check_scoped()
    permissions = "/auth/v1/users/page_reader/permissions"
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.post(
        permissions,
        {"resource": "unit_inputs", "resource_type": "table", "type": "read"},
    )
    _as(api, "page_reader", "page_reader")
    assert pages() == expected
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    revoked = api.request_raw(
        "DELETE", permissions + "?resource=unit_inputs&resourceType=table"
    )
    assert revoked.status_code == 204, revoked.text
    check_scoped()
    api._server.restart()
    check_scoped()


@pytest.mark.e2e_resource("antfly_process")
def test_hierarchy_member_hint_requires_source_access(
    auth_api: AuthApi,  # noqa: F811 - imported pytest fixture
    echo_generator,  # noqa: F811 - imported pytest fixtures
):
    # Ordered member scans require retained snapshot storage, provided by
    # the standalone fixture. Split servers need an external artifact store.
    api = auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for name in ("member_inputs", "member_outputs"):
        api.create_table(name, {"num_shards": 1})
    api.batch_write(
        "member_inputs",
        {"inserts": {"source": {"org": "one", "title": "Protected member input"}}},
    )
    api.put(
        "/tables/member_outputs/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "member_inputs", "key_from": "/source"},
                    "fields": ["title"],
                }
            },
        ),
    )
    create_index_with_retry(
        api,
        "member_outputs",
        "brief_text",
        {
            "type": "full_text",
            "sources": [{"artifact": "brief", "field": "statement"}],
        },
    )
    _create_user(
        api, "member_reader", [("member_inputs", "read"), ("member_outputs", "read")]
    )
    _create_user(api, "member_output_only", [("member_outputs", "read")])
    api.batch_write(
        "member_outputs",
        {
            "inserts": {"generated": {"body": "public owner", "source": "source"}},
            "sync_level": "enrichments",
        },
    )
    members = {
        "hierarchy": {
            "children": {
                "parent": {"level": "source", "id": "generated"},
                "level": "member",
                "artifact": "brief",
                "literal_hint": {
                    "index": "brief_text",
                    "field": "statement",
                    "contains": "Protected",
                },
            }
        },
        "fields": ["statement"],
        "order_by": [{"field": "_hierarchy.position"}],
        "limit": 5,
    }

    path = "/tables/member_outputs/query"
    _as(api, "member_reader", "member_reader")
    assert _wait_until(
        lambda: (
            "Protected member input"
            in (_statement(api, "member_outputs", "generated", "brief") or "")
        ),
        timeout=20,
    ), api._server.debug_logs()
    result = api.post(path, members)["responses"][0]["hits"]["hits"]
    assert "Protected member input" in json.dumps(result), result
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(
        "/auth/v1/users/member_reader/row-filters/member_inputs",
        {"term": {"org": "one"}},
    )
    for user in ("member_reader", "member_output_only"):
        _as(api, user, user)
        denied = api.request_raw("POST", path, json=members)
        assert denied.status_code == 403, denied.text
        assert "Protected member input" not in denied.text
        assert '"hits"' not in denied.text


def _record_revocation(request, step, *responses):
    # Bind the observed status codes to the exact backend and scenario. Keep
    # identifiers, credentials, model input and response bodies out of JUnit.
    statuses = ":".join(str(response.status_code) for response in responses)
    request.node.user_properties.append(
        (f"query_revocation.{step}", f"{request.node.name}:{statuses}")
    )


def _assert_query_withheld(response, markers, statuses=(403,)):
    """Even a partial page, a profile or an empty SSE frame is a release."""
    assert response.status_code in statuses, response.status_code
    if response.status_code in (401, 403):
        # The denial replaces a buffered success or overload in its entirety.
        # Never print the original headers, which may identify a private job.
        assert not {"location", "retry-after"}.intersection(
            name.lower() for name in response.headers
        )
    content = response.text
    for marker in (
        '"responses"',
        '"hits"',
        '"total"',
        '"profile"',
        '"graph_results"',
        '"_highlights"',
        '"highlight"',
        '"_source"',
        '"_embeddings"',
        '"aggregations"',
        '"buckets"',
        '"generation"',
        '"research_state"',
        "event:",
        *markers,
    ):
        assert marker not in content


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-raft", "encrypted-quepaxa"], indirect=True
)
def test_default_text_rechecks_generated_chunk_source_grants(
    request,
    derived_artifact_auth_api,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("text_inputs", {"num_shards": 1})
    output = _ProjectionTable(api, "text_outputs", 1, populated=False)
    # Leave a real tombstone in this shard's ordinal domain before attaching
    # any producers. An exclusion-only query must not revive the deleted row
    # when it starts from all visible documents.
    api.batch_write(
        "text_outputs",
        {
            "inserts": {"retired": {"text": "inland", "title": secrets.token_hex(24)}},
            "sync_level": "full_index",
        },
    )
    api.batch_write(
        "text_outputs", {"deletes": ["retired"], "sync_level": "full_index"}
    )
    private = "celadon " + secrets.token_hex(20)
    api.batch_write(
        "text_inputs",
        {"inserts": {"ref": {"org": "restricted", "title": private}}},
    )
    artifacts = "/tables/text_outputs/artifacts"
    api.put(
        f"{artifacts}/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "text_inputs", "key_from": "/source"},
                    "fields": ["title"],
                }
            },
        ),
    )
    # Both the active index and another physical index get these postings
    # from the producer. Neither consumer names the brief or its chunks.
    api.put(
        f"{artifacts}/passages/enrichment",
        {
            "kind": "chunk",
            "field": "statement",
            "source_artifact_name": "brief",
            "full_text_index": True,
            "chunk_size": 512,
        },
    )
    api.put(
        f"{artifacts}/public_chunks/enrichment",
        {"kind": "chunk", "field": "text", "chunk_size": 512},
    )
    output.create_index("other_text", {"type": "full_text"})
    output.create_index(
        "public_text",
        {
            "type": "full_text",
            "sources": [{"artifact": "public_chunks", "field": "text"}],
        },
    )
    api.batch_write(
        "text_outputs",
        {
            "inserts": {
                "owner": {"source": "ref", "body": "public owner", "text": "coast"}
            },
            "sync_level": "enrichments",
        },
    )
    reader = "text_reader"
    _create_user(api, reader, [("text_inputs", "read"), ("text_outputs", "read")])
    account = f"/auth/v1/users/{reader}"
    token = api.post(f"{account}/api-keys", {"name": "text-reader"})
    headers = {"Authorization": f"Bearer {token['encoded']}"}
    public = {
        "full_text_index": "public_text",
        "full_text_search": {"field": "text", "match": "coast"},
        "fields": ["text"],
    }
    ranked = {
        "full_text_search": {"field": "statement", "match": "celadon"},
        "fields": ["statement"],
        "hierarchy": {"ancestors": {"source": {"fields": ["body"]}}},
    }
    pages = (ranked, {**ranked, "full_text_index": "other_text"})

    def read(query):
        return api.request_raw(
            "POST", "/tables/text_outputs/query", json=query, headers=headers
        )

    def published(query):
        response = read(query)
        if _setup_unavailable(response):
            return False
        assert response.status_code == 200, response.status_code
        return bool(response.json()["responses"][0]["hits"]["hits"])

    def filter_count(step, value, allowed, *, exclude=False):
        # A filter-only request searches the mixed default index. Member
        # predicates use the stored parent, which supports an exact term
        # but cannot run the analyzed match produced by a query string.
        predicate = "exclusion_query" if exclude else "filter_query"
        response = read(
            {
                predicate: {"term": {"path": "/text", "value": value}},
                "count": True,
                "limit": 0,
                "fields": [],
            }
        )
        expected = 200 if allowed else 403
        if response.status_code != expected:
            # Never emit arbitrary server messages or a returned source row.
            try:
                detail = response.json()
            except ValueError:
                detail = None
            code = None
            if isinstance(detail, dict):
                code = detail.get("code") or detail.get("error")
            if code not in (
                "unsupported_query_request",
                "invalid_query_request",
                "query_candidate_budget_exceeded",
                "value_verification_requires_scan",
                "value_verification_limit_exceeded",
                "index_rebuilding",
                "storage_read_temporarily_unavailable",
                "distributed_query_unavailable",
            ):
                code = "unexpected_response"
            pytest.fail(
                f"{step} {predicate} count expected HTTP {expected}, "
                f"received {response.status_code} ({code})"
            )
        return response

    def check(step, allowed):
        # The same bearer can still search an independent producer on the
        # output table. A blanket denial of all its text indexes is wrong.
        control = read(public)
        assert control.status_code == 200, control.status_code
        (chunk,) = control.json()["responses"][0]["hits"]["hits"]
        assert (
            chunk["_id"]
            == "af1:chunk:" + _artifact_identity("owner", "public_chunks") + ":0"
        )
        assert private not in control.text
        responses = [control]
        for query in pages:
            # A count has no document projection to trigger a grant check.
            count = {**query, "count": True, "limit": 0, "fields": []}
            del count["hierarchy"]
            page, total = read(query), read(count)
            responses.extend((page, total))
            if not allowed:
                for response in (page, total):
                    _assert_query_withheld(
                        response, (private, "celadon", "af1:chunk:", "public owner")
                    )
                continue
            assert page.status_code == total.status_code == 200
            (hit,) = page.json()["responses"][0]["hits"]["hits"]
            assert (
                hit["_id"]
                == "af1:chunk:" + _artifact_identity("owner", "passages") + ":0"
            )
            assert private in hit["_source"]["statement"]
            assert hit["hierarchy"]["ancestors"]["source"]["document"] == {
                "body": "public owner"
            }
            counted = total.json()["responses"][0]["hits"]
            assert counted["hits"] == [] and counted["total"]["value"] == 1
        ordered = read(
            {
                "filter_query": {"term": {"path": "/text", "value": "coast"}},
                "order_by": [{"field": "_id"}],
                "limit": 2,
                "fields": [],
            }
        )
        # One primary and its opted-in passage share the same parent.
        # Both zero and nonzero exclusion-only counts require its source
        # grant, even without a ranking query or any document projection.
        for exclude, value, expected in (
            (False, "coast", 2),
            (True, "coast", 0),
            (True, "missing", 2),
        ):
            filtered = filter_count(step, value, allowed, exclude=exclude)
            responses.append(filtered)
            if not allowed:
                _assert_query_withheld(
                    filtered, (private, "celadon", "af1:chunk:", "public owner")
                )
                continue
            counted = filtered.json()["responses"][0]["hits"]
            assert counted["hits"] == [] and counted["total"]["value"] == expected
            if not exclude:
                assert ordered.status_code == 200, ordered.status_code
                visible = ordered.json()["responses"][0]["hits"]
                assert visible["total"] == counted["total"]
                passage = "af1:chunk:" + _artifact_identity("owner", "passages") + ":0"
                assert [hit["_id"] for hit in visible["hits"]] == [passage, "owner"]
        if not allowed:
            _assert_query_withheld(
                ordered, (private, "celadon", "af1:chunk:", "public owner")
            )
        _record_revocation(request, step, *responses)

    assert _wait_until(lambda: all(published(query) for query in (public, *pages)))
    check("default-text-initial", True)
    empty = filter_count("default-text-no-match", "missing", True)
    counted = empty.json()["responses"][0]["hits"]
    assert counted["hits"] == [] and counted["total"]["value"] == 0
    echo_generator.stop()
    policy = f"{account}/row-filters/text_inputs"
    api.put(policy, {"term": {"org": "public"}})
    check("default-text-filtered", False)
    api.delete(policy)
    check("default-text-unfiltered", True)
    permissions = f"{account}/permissions"
    removed = api.request_raw(
        "DELETE", f"{permissions}?resource=text_inputs&resourceType=table"
    )
    assert removed.status_code == 204, removed.status_code
    check("default-text-revoked", False)
    _restart_artifact_cluster(api)
    assert _wait_until(lambda: published(public))
    check("default-text-cold-revoked", False)
    api.post(
        permissions,
        {"resource": "text_inputs", "resource_type": "table", "type": "read"},
    )
    check("default-text-regranted", True)


def _assert_revoked_stream(response, expected_ids):
    # An authorized hit may precede a grant change. The single terminal
    # error must carry no model diagnostics, further data or completion.
    assert response.status_code == 200
    assert response.headers["Content-Type"].startswith("text/event-stream")
    body = response.text.replace("\r\n", "\n")
    assert body.endswith("\n\n")
    ids = []
    frames = body[:-2].split("\n\n")
    for index, frame in enumerate(frames):
        event, *data = frame.split("\n")
        assert event.startswith("event: ") and data
        assert all(line.startswith("data: ") for line in data)
        assert event not in ("event: generation", "event: done")
        if index == len(frames) - 1:
            assert event == "event: error"
            assert len(data) == 1 and json.loads(data[0][6:]) == {"error": "Forbidden"}
        elif event == "event: hit":
            ids.append(json.loads("\n".join(line[6:] for line in data))["_id"])
        else:
            assert event != "event: error"
    assert sorted(ids) == sorted(expected_ids)


def _check_model_revision(
    api, server, path, query, reader, filter_path, markers, *, downstream_reranker=None
):
    # Change the source policy after admission, once the model has processed
    # its input. Restoring it must not revive an older request.
    if downstream_reranker is not None:
        before = downstream_reranker.requests_received
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    updated = threading.Event()

    def change_source_filter(inputs=None):
        # Ignore background enrichment requests on the same provider.
        if inputs is not None and query["semantic_search"] not in inputs:
            return
        server.before_reply = None
        api.put(filter_path, {"term": {"org": "unavailable"}})
        removed = api.request_raw("DELETE", filter_path)
        assert removed.status_code in (200, 204), removed.text
        updated.set()

    server.before_reply = change_source_filter
    try:
        blocked = requests.post(
            api.url + path, auth=(reader, reader), json=query, timeout=30
        )
    finally:
        server.before_reply = None
    assert updated.is_set(), blocked.status_code
    _assert_query_withheld(blocked, markers)
    if downstream_reranker is not None:
        assert downstream_reranker.requests_received == before
    _as(api, reader, reader)
    fresh = api.post(path, query)["responses"][0]
    assert fresh["profile"]["reranker"]["documents_reranked"] > 0, fresh
    if downstream_reranker is not None:
        assert downstream_reranker.requests_received > before
    return fresh, blocked


def _assert_compaction_blocked(response, source_ids, *, stream, revoked, status=403):
    # Already delivered hits cannot be recalled. The summary was still in
    # flight, so neither diagnostics nor another model call may follow it.
    content = response.text
    for fragment in (
        "restricted summary fact",
        "restricted final answer",
        "context_management",
        "event: generation",
        "event: done",
        '"generation"',
        '"summary_model"',
    ):
        assert fragment not in content
    if revoked and stream:
        _assert_revoked_stream(response, source_ids)
    else:
        _assert_query_withheld(response, source_ids, (status,))


def _check_compacted_answer(
    api, generator, key, query, source_ids, *, stream=False, revoke=None, denied=None
):
    """Force protected hits through separate summarization and answer calls."""
    summary = "gpt-4.1-mini"
    answer = "gpt-4.1"
    facts = "restricted summary fact"
    completion = "restricted final answer"
    calls = []
    provider = {"provider": "openai", "url": generator.url, "api_key": "fixture-key"}
    body = {
        "query": "summarize the results",
        "stream": stream,
        "queries": [query],
        "steps": {"generation": {}},
        "generator": {**provider, "model": answer, "max_tokens": 100},
        # Keep the records small. Only the rendered evidence exceeds the
        # destination budget, just as it would for a large source document.
        "document_renderer": "{{this.id}} {{encodeToon this.fields}} " + "x" * 6000,
        "context_management": {
            "context_window_tokens": 5000,
            "target_input_tokens": 3800,
            "reserved_output_tokens": 1000,
            "summarizer_context_window_tokens": 64000,
            "summarizer": {**provider, "model": summary},
            "max_summary_batches": 1,
        },
    }
    assert source_ids and not (revoke and denied)

    def reply(payload):
        calls.append(payload["model"])
        if calls == [summary]:
            text = payload["messages"][1]["content"]
            frame = json.loads(
                text.removeprefix("<compaction_input>").removesuffix(
                    "</compaction_input>"
                )
            )
            (tool,) = [m for m in frame["messages"] if m["role"] == "tool"]
            assert tool["tool_call_id"] == "antfly_context_evidence"
            assert sorted(tool["source_ids"]) == sorted(source_ids)
            assert all(f"id={identity}" in tool["content"] for identity in source_ids)
            value = json.dumps(
                {
                    "conversation": facts,
                    "tool_evidence": [
                        {
                            "tool_call_id": tool["tool_call_id"],
                            "tool_name": "assembled_evidence",
                            "facts": facts,
                            "source_ids": tool["source_ids"],
                        }
                    ],
                    "unresolved_tool_calls": [],
                }
            )
            if revoke:
                revoke()
        else:
            assert calls == [summary, answer]
            prompt = json.dumps(payload["messages"])
            assert facts in prompt and "conversation_memory" in prompt
            assert all(identity in prompt for identity in source_ids)
            value = completion
        return json.dumps(
            {
                "choices": [
                    {
                        "message": {"role": "assistant", "content": value},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10},
            }
        ).encode()

    original = generator.reply
    generator.reply = reply
    try:
        # Do not hold the admin client's request lock during the callback.
        response = requests.post(
            api.url + "/agents/retrieval",
            headers={"Authorization": f"Bearer {key['encoded']}"},
            json=body,
            timeout=60,
        )
    finally:
        generator.reply = original
    assert not generator.errors, generator.errors
    if revoke or denied:
        assert calls == ([summary] if revoke else [])
        _assert_compaction_blocked(
            response,
            source_ids,
            stream=stream,
            revoked=bool(revoke),
            status=denied or 403,
        )
        return response
    assert calls == [summary, answer], response.status_code
    assert response.status_code == 200
    if stream:
        frames = response.text
        assert frames.index("event: hit") < frames.index("event: context_management")
        assert frames.index("event: context_management") < frames.index(
            "event: generation"
        )
        assert completion in frames and "event: done" in frames
        assert "event: error" not in frames
    else:
        result = response.json()
        assert result["generation"] == completion
        assert result["usage"]["llm_calls"] == 2
        (event,) = result["context_management"]
        assert event["summary_model"] == summary
        assert event["diagnostics"]["batches"] == 1
    return response


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("name", ["Location", "retry-AFTER"])
def test_query_denial_discards_success_and_retry_headers(status, name):
    response = requests.Response()
    response.status_code = status
    response._content = b'{"error":"forbidden"}'
    response.headers["Content-Type"] = "application/json"
    _assert_query_withheld(response, (), (status,))
    response.headers[name] = "/jobs/private" if name == "Location" else "1"
    with pytest.raises(AssertionError):
        _assert_query_withheld(response, (), (status,))


def test_summary_revocation_rejects_partial_delivery_and_unavailable_responses():
    from types import SimpleNamespace

    def check(code, content, *, stream=False, revoked=True):
        response = SimpleNamespace(
            status_code=code,
            text=content,
            headers={"Content-Type": "text/event-stream"},
        )
        _assert_compaction_blocked(
            response, ["af1:chunk:restricted"], stream=stream, revoked=revoked
        )

    failure = 'event: error\ndata: {"error":"Forbidden"}\n\n'
    interrupted = 'event: hit\ndata: {"_id":"af1:chunk:restricted"}\n\n' + failure
    check(403, '{"code":"Forbidden"}')
    check(200, interrupted, stream=True)
    for invalid in (
        interrupted[:-1],
        interrupted.replace("af1:chunk:restricted", "af1:chunk:other"),
        interrupted.replace(failure, "") + interrupted,
    ):
        with pytest.raises(AssertionError):
            check(200, invalid, stream=True)
    for leaked in (
        "event: context_management",
        "event: generation",
        "event: done",
        "event: hit",
        'data: {"_id":"af1:chunk:restricted"}',
        failure,
    ):
        with pytest.raises(AssertionError):
            check(200, interrupted + leaked, stream=True)
    for invalid in ('{"error":"Forbidden","detail":"secret"}', '{"error":"Busy"}'):
        with pytest.raises(AssertionError):
            check(
                200, interrupted.replace('{"error":"Forbidden"}', invalid), stream=True
            )
    with pytest.raises(AssertionError):
        check(200, interrupted, stream=True, revoked=False)
    with pytest.raises(AssertionError):
        check(503, "unavailable")
    for private in (
        "restricted summary fact",
        "restricted final answer",
        "af1:chunk:restricted",
        '"graph_results"',
        '"_highlights"',
        '"profile"',
        '"_embeddings"',
        '"buckets"',
        '"total"',
        "event: error",
    ):
        with pytest.raises(AssertionError):
            check(403, private)


def _check_compacted_vector_roles(api, embedder, reranker, ranking, request):
    from test_context_sources import EchoGenerator

    # QuePaxa writes and reads enter different data voters. Run this only
    # after all three shards have finished producing their remote artifacts.
    ingress = _retrieval_ingress(api)
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
    reader = "summary_reader"
    _create_user(
        ingress, reader, [("vector_inputs", "read"), ("vector_outputs", "read")]
    )
    owner = f"/auth/v1/users/{reader}"
    token = ingress.post(f"{owner}/api-keys", {"name": "summary"})
    role = "role:summary-input"
    ingress.post(f"{owner}/roles", {"role": role})
    policy = f"/auth/v1/subjects/{role}/row-filters/vector_inputs"
    query = {
        key: ranking[key]
        for key in ("semantic_search", "indexes", "full_text_search", "reranker")
    }
    query["limit"] = 5

    def ready():
        response = ingress.request_raw(
            "POST", "/tables/vector_outputs/query", json=query, timeout=15
        )
        if _setup_unavailable(response):
            return None
        assert response.status_code == 200, response.status_code
        hits = response.json()["responses"][0]["hits"]["hits"]
        if any("semantic" in hit.get("_index_scores", {}) for hit in hits):
            return [hit["_id"] for hit in hits]
        return None

    ids = _wait_until(ready, timeout=30)
    assert ids, "semantic projection not ready at the retrieval ingress"
    generator = EchoGenerator()
    original = embedder.before_reply

    def retrieve(probe, **kwargs):
        # A distinct search string makes an unexpected provider call
        # observable even if the admitted request warmed the query cache.
        text = f"protected summary {probe}"
        embeddings = []
        embedder.before_reply = lambda inputs: embeddings.extend(
            item for item in inputs if item == text
        )
        before = reranker.requests_received
        response = _check_compacted_answer(
            ingress,
            generator,
            token,
            {**query, "table": "vector_outputs", "semantic_search": text},
            ids,
            **kwargs,
        )
        if kwargs.get("denied"):
            assert not embeddings and reranker.requests_received == before
        else:
            assert embeddings and reranker.requests_received > before
        return response

    def restrict():
        ingress.put(policy, {"term": {"org": "unavailable"}})

    def replace_and_restore():
        restrict()
        ingress.delete(policy)

    try:
        retrieve("allowed")
        # Replacing the grant before the summarizer answers cannot permit
        # a model handoff under a different authorization revision.
        replaced = retrieve("regranted", revoke=replace_and_restore)
        withdrawn = retrieve("withdrawn", stream=True, revoke=restrict)
        public = requests.get(
            ingress.url + "/tables/vector_outputs/documents/generated?fields=body",
            headers={"Authorization": f"Bearer {token['encoded']}"},
            timeout=15,
        )
        assert public.status_code == 200 and public.json()["body"] == "public owner"
        denied = retrieve("blocked", denied=403)
        ingress.delete(policy)
        retrieve("restored", stream=True)
        _record_revocation(request, "summary", replaced, withdrawn, denied)
    finally:
        embedder.before_reply = original
        generator.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_semantic_template_rechecks_grant_before_each_fetch(
    request, hierarchy_auth_api, progressive_openai_embedder
):
    from test_sparse import _TextServer

    api = hierarchy_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    table = "template_docs"
    reader = "template_reader"
    api.create_table(table, {"num_shards": 1})
    create_index_with_retry(
        api,
        table,
        "semantic",
        {
            "type": "embeddings",
            "field": "body",
            "dimension": 3,
            "embedder": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": progressive_openai_embedder.url,
            },
        },
    )
    marker = "protected alpha document"
    api.batch_write(
        table,
        {"inserts": {"doc:a": {"body": marker}}, "sync_level": "full_index"},
    )
    _create_user(api, reader, [(table, "read")])
    policy = f"/auth/v1/users/{reader}/row-filters/{table}"
    changed = Future()
    downloads = []
    embeddings = []

    def withdraw_and_restore(path):
        downloads.append(path)
        if len(downloads) != 1:
            return
        try:
            api.put(policy, {"term": {"org": "unavailable"}})
            removed = api.request_raw("DELETE", policy)
            assert removed.status_code in (200, 204), removed.status_code
        except Exception as exc:
            changed.set_exception(exc)
        else:
            changed.set_result(None)

    text = _TextServer(
        {
            "/first": (200, "text/plain", "alpha probe"),
            "/next": (200, "text/plain", "template continuation"),
        },
        before_reply=withdraw_and_restore,
    )
    previous = progressive_openai_embedder.before_reply
    progressive_openai_embedder.before_reply = lambda inputs: embeddings.extend(
        item for item in inputs if "alpha probe" in item
    )

    def submit():
        return requests.post(
            api.url + f"/tables/{table}/query",
            auth=(reader, reader),
            json={
                "semantic_search": text.url + "/first",
                "embedding_template": '{{remoteText url=this}} {{remoteText url="'
                + text.url
                + '/next"}}',
                "indexes": ["semantic"],
                "limit": 1,
            },
            timeout=30,
        )

    try:
        blocked = submit()
        assert changed.done(), blocked.status_code
        changed.result()
        _assert_query_withheld(blocked, (marker, "doc:a"))
        assert downloads == ["/first"]
        assert not embeddings

        # A fresh admission can use both inputs under the restored policy.
        accepted = submit()
        assert accepted.status_code == 200, accepted.status_code
        assert downloads == ["/first", "/first", "/next"]
        assert len(embeddings) == 1 and "template continuation" in embeddings[0]
        assert accepted.json()["responses"][0]["hits"]["hits"][0]["_id"] == "doc:a"
        _record_revocation(request, "template-fetch", blocked, accepted)
    finally:
        progressive_openai_embedder.before_reply = previous
        text.stop()


def _check_embedding_retry_revocation(
    api, embedder, reranker, path, query, reader, filter_path, markers
):
    # Only this query uses the probe text. The fixture's background enrichment
    # calls remain successful, including during the transient reply.
    probe = "protected vector retry revision probe"
    payload = {**query, "semantic_search": probe}
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    changed = Future()
    calls = []
    before = reranker.requests_received
    phase = "withdrawn"

    def reply(inputs):
        if probe not in inputs:
            return None
        calls.append(phase)
        if calls.count(phase) != 1:
            return None
        if phase == "withdrawn":
            try:
                api.put(filter_path, {"term": {"org": "unavailable"}})
                removed = api.request_raw("DELETE", filter_path)
                assert removed.status_code in (200, 204), removed.status_code
            except Exception as exc:
                changed.set_exception(exc)
            else:
                changed.set_result(None)
        return 503

    def submit():
        return requests.post(
            api.url + path, auth=(reader, reader), json=payload, timeout=30
        )

    previous = embedder.before_reply
    embedder.before_reply = reply
    try:
        blocked = submit()
        assert changed.done(), blocked.status_code
        changed.result()
        _assert_query_withheld(blocked, markers)
        assert calls == ["withdrawn"]
        assert reranker.requests_received == before

        # The same input on fresh admission must actually retry the 503.
        # Neither a cached result nor a non-retrying provider proves this.
        phase = "fresh"
        allowed = submit()
        assert calls == ["withdrawn", "fresh", "fresh"]
        assert allowed.status_code == 200, allowed.status_code
        fresh = allowed.json()["responses"][0]
        assert fresh["profile"]["reranker"]["documents_reranked"] > 0
        assert fresh["aggregations"]["owners"]["buckets"][0]["key"] == "generated"
        assert reranker.requests_received > before
    finally:
        embedder.before_reply = previous


def _check_embedding_role_revocation(
    api, embedder, reranker, path, query, markers, request
):
    # Issue the key before role membership. The source policy changes while
    # embedding, with the key, direct grants and output owner left intact.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    owner = "/auth/v1/users/vector_reader"
    token = api.post(f"{owner}/api-keys", {"name": "embedding-role"})
    bearer = {"Authorization": f"Bearer {token['encoded']}"}
    role = "role:vector-source"
    policy = f"/auth/v1/subjects/{role}/row-filters/vector_inputs"
    api.post(f"{owner}/roles", {"role": role})
    before = reranker.requests_received
    calls = []

    def restrict_source(inputs):
        # Ignore enrichment work sharing the same model endpoint.
        if query["semantic_search"] in inputs:
            api.put(policy, {"term": {"org": "unavailable"}})
            calls.append("restricted")
        elif retry["semantic_search"] in inputs:
            calls.append("unexpected retry")

    def denied(payload, **credentials):
        response = requests.post(
            api.url + path, json=payload, timeout=30, **credentials
        )
        _assert_query_withheld(response, markers)
        assert reranker.requests_received == before
        return response

    retry = {**query, "semantic_search": "uncached vector role retry"}
    embedder.before_reply = restrict_source
    try:
        restricted = denied(query, headers=bearer)
        assert calls == ["restricted"]
        public = requests.get(
            api.url + "/tables/vector_outputs/documents/generated?fields=body",
            headers=bearer,
            timeout=15,
        )
        assert public.status_code == 200, public.text
        assert public.json()["body"] == "public owner"
        key_retry = denied(retry, headers=bearer)
        owner_retry = denied(retry, auth=("vector_reader", "vector_reader"))
        assert calls == ["restricted"]
    finally:
        embedder.before_reply = None
    api.delete(policy)
    restored = requests.post(api.url + path, headers=bearer, json=query, timeout=30)
    assert restored.status_code == 200, restored.text
    fresh = restored.json()["responses"][0]
    assert fresh["profile"]["reranker"]["documents_reranked"] > 0, fresh
    assert fresh["aggregations"]["owners"]["buckets"][0]["key"] == "generated", fresh
    _record_revocation(request, "embedding-role", restricted, key_retry, owner_retry)
    fresh, withdrawn, rejected = _withdraw_embedding_key(
        api, embedder, reranker, path, query, "vector_reader", token, markers
    )
    assert fresh["aggregations"]["owners"]["buckets"][0]["key"] == "generated", fresh
    _record_revocation(request, "embedding-key", withdrawn, rejected)


def _withdraw_embedding_key(
    api, embedder, reranker, path, query, reader, token, markers
):
    # Leave both the source and output grants intact. Withdrawing just this
    # credential during query embedding must prevent the reranker from seeing
    # candidates. Use distinct input on retry so a cache hit cannot hide work.
    before = reranker.requests_received
    pending = {**query, "semantic_search": "protected vector key probe"}
    retry = {**query, "semantic_search": "uncached vector key retry"}
    bearer = {"Authorization": f"Bearer {token['encoded']}"}
    changed = Future()
    calls = []

    def withdraw_key(inputs):
        if pending["semantic_search"] in inputs:
            calls.append("withdrawn")
            try:
                response = api.request_raw(
                    "DELETE",
                    f"/auth/v1/users/{reader}/api-keys/{token['key_id']}",
                    timeout=60,
                )
                assert response.status_code == 204, response.text
            except Exception as exc:
                changed.set_exception(exc)
            else:
                changed.set_result(None)
        elif retry["semantic_search"] in inputs:
            calls.append("unexpected retry")

    embedder.before_reply = withdraw_key
    denials = []
    try:
        for payload, statuses in ((pending, (401, 403)), (retry, (401,))):
            blocked = requests.post(
                api.url + path, json=payload, headers=bearer, timeout=60
            )
            assert changed.done(), blocked.text
            changed.result()
            _assert_query_withheld(blocked, markers, statuses)
            denials.append(blocked)
            assert reranker.requests_received == before
        assert calls == ["withdrawn"]
    finally:
        embedder.before_reply = None
    allowed = requests.post(
        api.url + path, auth=(reader, reader), json=pending, timeout=30
    )
    assert allowed.status_code == 200, allowed.text
    fresh = allowed.json()["responses"][0]
    assert fresh["profile"]["reranker"]["documents_reranked"] > 0, fresh
    assert reranker.requests_received > before
    return fresh, *denials


def _check_rerank_key_revocation(api, server, path, query, reader, markers):
    # Revoke only the credential after the model received the candidates.
    # The owner's unchanged grants cannot authorize any part of the response.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    keys = f"/auth/v1/users/{reader}/api-keys"
    token = api.post(keys, {"name": "rerank-revocation"})
    bearer = {"Authorization": f"Bearer {token['encoded']}"}
    revoked = threading.Event()

    def revoke_key():
        server.before_reply = None
        api.delete(f"{keys}/{token['key_id']}")
        revoked.set()

    server.before_reply = revoke_key
    try:
        blocked = requests.post(api.url + path, headers=bearer, json=query, timeout=30)
    finally:
        server.before_reply = None
    assert revoked.is_set(), blocked.status_code
    _assert_query_withheld(blocked, markers, (401, 403))
    before = server.requests_received
    retry = requests.post(api.url + path, headers=bearer, json=query, timeout=30)
    _assert_query_withheld(retry, markers, (401,))
    assert server.requests_received == before
    _as(api, reader, reader)
    fresh = api.post(path, query)["responses"][0]
    assert fresh["profile"]["reranker"]["documents_reranked"] > 0, fresh
    assert server.requests_received > before
    return fresh, blocked, retry


@pytest.mark.e2e_resource("antfly_process")
@_projection_cases()
def test_artifact_vector_search_requires_source_access(
    request,
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811 - imported pytest fixture
    progressive_openai_embedder,
    inference_embedder,
    inference_reranker_server,
    num_shards,
    populated,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("vector_inputs", {"num_shards": num_shards})
    output = _ProjectionTable(api, "vector_outputs", num_shards, populated)
    api.batch_write(
        "vector_inputs",
        {"inserts": {"source": {"org": "private", "title": "Protected vector input"}}},
    )
    # The generator alone creates this marker. No source row or index
    # definition contains it, so a cold scan also exercises derived storage.
    generated_marker = "78b80ef95d4a189a9e9214cb09198ec4"
    echo_generator.statement_prefix = generated_marker + " "
    artifacts = "/tables/vector_outputs/artifacts"
    api.put(
        f"{artifacts}/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "vector_inputs", "key_from": "/source"},
                    "fields": ["title"],
                }
            },
        ),
    )
    # A public chunk index provides ranked hits independently of the
    # restricted producer. Only the nested projection needs source access.
    for name, source in (
        ("chunks", {"field": "statement", "source_artifact_name": "brief"}),
        ("public_chunks", {"field": "text"}),
    ):
        api.put(
            f"{artifacts}/{name}/enrichment",
            {
                "kind": "chunk",
                **source,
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
    output.create_index(
        "public_chunks_text",
        {
            "type": "full_text",
            "sources": [{"artifact": "public_chunks", "field": "text"}],
        },
    )
    embedding_config = {
        "kind": "embedding",
        "expected_dims": 3,
        "producer": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": progressive_openai_embedder.url,
        },
    }
    for name, index, source in (
        ("dense", "semantic", {"field": "text", "source_artifact_name": "chunks"}),
        ("public_dense", "public_vectors", {"field": "body"}),
    ):
        api.put(f"{artifacts}/{name}/enrichment", {**embedding_config, **source})
        output.create_index(
            index,
            {"type": "embeddings", "sources": [{"artifact": name}]},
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
                "api_url": inference_embedder,
            },
        },
    )
    output.create_index(
        "lexical",
        {"type": "embeddings", "sparse": True, "sources": [{"artifact": "terms"}]},
    )
    for reader in ("vector_reader", "vector_filtered"):
        _create_user(
            api, reader, [("vector_inputs", "read"), ("vector_outputs", "read")]
        )
    _create_user(api, "vector_output_only", [("vector_outputs", "read")])
    api.put(
        "/auth/v1/users/vector_filtered/row-filters/vector_inputs",
        {"term": {"org": "public"}},
    )
    api.batch_write(
        "vector_outputs",
        {
            "inserts": {
                "generated": {
                    "body": "public owner",
                    "text": "public passage",
                    "source": "source",
                }
            },
            "sync_level": "enrichments",
        },
    )
    # The very first publication must carry the source image needed by
    # the matching row filter below, before any reader warms the indexes.
    output_id = api.get("/tables/vector_outputs")["table_id"]
    owner_url = _artifact_owner_url(api, output_id, "generated")
    publication = _wait_until(
        lambda: _artifact_publication_manifest(owner_url, "generated", "brief"),
        timeout=30,
    )
    assert publication, "first vector brief lacks a bound input manifest"
    assert any(
        row["key"] == "source" and row.get("row_digest", "").startswith("sha256:")
        for row in publication["inputs"]
    ), ("missing first-publication source row digest", publication["format"])

    query_path = "/tables/vector_outputs/query"
    search = {
        "embeddings": {"semantic": [1.0, 0.0, 0.0]},
        "indexes": ["semantic"],
        "limit": 5,
    }
    semantic = {
        "semantic_search": "protected vector input",
        "indexes": ["semantic"],
        "limit": 5,
    }
    sparse = {
        "embeddings": {"lexical": {"indices": [7, 42], "values": [1.0, 0.5]}},
        "indexes": ["lexical"],
        "limit": 5,
    }
    combined_vectors = {
        "embeddings": {**sparse["embeddings"], "public_vectors": [1.0, 0.0, 0.0]},
        "indexes": ["public_vectors", "lexical"],
        "limit": 5,
    }
    public_projection = {
        "embeddings": {"public_vectors": [1.0, 0.0, 0.0]},
        "indexes": ["public_vectors"],
        "fields": ["body", "_embeddings.public_dense"],
        "limit": 5,
    }
    # Parent buckets disclose membership in the protected chunk window,
    # including when a public vector also contributes to the ranking.
    facets = {"owners": {"type": "terms", "field": "_parent_doc_key", "size": 10}}
    aggregated = tuple(
        {**query, "aggregations": facets}
        for query in (search, sparse, combined_vectors)
    )
    reranked = {
        "aggregations": facets,
        **sparse,
        "full_text_search": {"field": "body", "match": "public"},
        "reranker": {
            "provider": "antfly",
            "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
            "url": inference_reranker_server.url,
            "field": "body",
        },
        "profile": True,
    }
    sparse_queries = (sparse, combined_vectors)
    count = {**search, "count": True}
    # Public text matches must not expose a restricted dense candidate
    # through the combined ranking, counts or highlighted snippets.
    hybrid = {
        **search,
        "full_text_search": {"field": "body", "match": "public"},
        "highlight": {"fields": ["body"]},
    }
    hybrid_count = {**hybrid, "count": True}

    def ranked(hierarchy):
        return {
            "full_text_index": "public_chunks_text",
            "full_text_search": {"field": "text", "match": "public"},
            "fields": ["text", "body"],
            "hierarchy": hierarchy,
            "limit": 5,
        }

    ordinary = ranked({"ancestors": {"source": {"fields": ["body"]}}})
    ordinary["highlight"] = {"fields": ["text"]}
    # Only the reranker requests the protected producer. Neither the
    # public text index nor the grouped response projects its output.
    parent_rerank = {
        **ranked({"group_by": {"level": "source", "matches": {"fields": ["text"]}}}),
        "reranker": {**reranked["reranker"], "field": "_artifacts.brief.statement"},
    }
    grouped_embedding = ranked(
        {
            "group_by": {
                "level": "source",
                "matches": {"fields": ["text", "_embeddings.dense"]},
            }
        }
    )
    grouped = {
        **grouped_embedding,
        "reranker": {**reranked["reranker"], "field": "text"},
        "profile": True,
    }
    nested = (
        parent_rerank,
        {**ordinary, "highlight": {"fields": ["_artifacts.brief.statement"]}},
        ranked({"ancestors": {"source": {"fields": ["body", "_chunks.chunks"]}}}),
        ranked({"ancestors": {"unit": {"fields": ["text", "_artifacts.brief"]}}}),
        grouped_embedding,
        grouped,
    )

    vector_observations = {}

    def has_generated_parent(hits):
        return any(
            (hit.get("hierarchy", {}).get("parent_doc_key") or hit["_id"])
            == "generated"
            for hit in hits["hits"]
        )

    def vector_ready(query):
        response = api.request_raw("POST", query_path, json=query)
        code = response.status_code
        vector_observations[code] = vector_observations.get(code, 0) + 1
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        hits = response.json()["responses"][0]["hits"]
        return hits if has_generated_parent(hits) else None

    seed_path = (
        "/tables/vector_outputs/documents/generated?fields=body,"
        "_chunks.chunks,_artifacts.dense,_artifacts.terms&artifact_view=seed"
    )

    def published_ids(seed):
        chunks = seed.get("_chunks", {}).get("chunks", [])
        if not chunks:
            return None
        chunk_ids = sorted(chunk["_chunk_id"] for chunk in chunks)
        assert len(chunk_ids) == len(set(chunk_ids)) <= search["limit"]
        for name in ("dense", "terms"):
            values = seed.get("_artifacts", {}).get(name, {}).get("value", [])
            if sorted(value["chunk_id"] for value in values) != chunk_ids:
                return None
        parent = _artifact_identity("generated", "chunks")
        return sorted(f"af1:chunk:{parent}:{chunk_id}" for chunk_id in chunk_ids)

    def complete_ranking():
        # Index publication can surface the first chunk while the rest of
        # this document is still being embedded. Establish the expected IDs
        # independently from the seed before taking an exact count baseline.
        hits = vector_ready(search)
        if not hits:
            return None
        response = api.request_raw("GET", seed_path)
        if _setup_unavailable(response):
            return None
        assert response.status_code == 200, response.status_code
        expected = published_ids(response.json())
        actual = sorted(hit["_id"] for hit in hits["hits"])
        assert len(set(actual)) == len(actual)
        if expected:
            assert set(actual) <= set(expected)
        if not expected or actual != expected:
            vector_observations["indexed"] = len(actual)
            vector_observations["published"] = len(expected or ())
            return None
        assert hits["total"] == {"relation": "exact", "value": len(expected)}
        return hits

    def assert_projections(*, allowed):
        # The bound brief has row evidence. Its chunks and vectors have no
        # independent source row commitment, so they require unfiltered reads.
        path = "/tables/vector_outputs/documents/generated?fields=body,"
        combined = api.get(path + "_chunks,_artifacts,_embeddings")
        assert combined["body"] == "public owner", combined
        assert combined["_embeddings"]["public_dense"], combined
        assert "public_dense" in combined["_artifacts"], combined
        expected = {
            "body": "public owner",
            "_embeddings": {"public_dense": combined["_embeddings"]["public_dense"]},
        }
        assert api.get(path + "_embeddings.public_dense") == expected
        # Seed export includes the actual per-chunk vectors.
        seed = api.get(seed_path)
        if allowed:
            assert published_ids(seed)
            assert "Protected vector input" in json.dumps(seed["_chunks"]), seed
            assert seed["_artifacts"]["dense"]["value"][0]["vector"], seed
            terms = seed["_artifacts"]["terms"]["value"][0]
            assert terms["indices"] == [7, 42] and len(terms["values"]) == 2, seed
        else:
            assert seed == {"body": "public owner"}, seed
        for field, name in (
            ("_chunks", "chunks"),
            ("_artifacts", "chunks"),
            ("_artifacts", "dense"),
            ("_artifacts", "terms"),
        ):
            named = api.get(f"{path}{field}.{name}")
            for result in (combined, named):
                assert result["body"] == "public owner", result
                assert (name in result.get(field, {})) == allowed, result
                if field == "_chunks" and allowed:
                    assert "Protected vector input" in json.dumps(result[field]), result
            if not allowed:
                assert named == {"body": "public owner"}, named
        return expected

    def assert_named_vector(expected):
        # The index name and the selected producer differ. Only the named
        # whole-document projection can accompany this ranked result.
        response = api.request_raw("POST", query_path, json=public_projection)
        assert response.status_code == 200, response.status_code
        (hit,) = response.json()["responses"][0]["hits"]["hits"]
        assert hit["_id"] == "generated"
        assert hit["_source"] == expected

    def assert_search_denied(*, cold=False):
        # Registration and a point lookup can both precede distributed
        # index readiness. Only the first public control may wait, and
        # only before the reranker has received a request.
        phase = "cold" if cold else "warm"
        can_wait = cold and isinstance(api, _ReplicatedArtifactApi)
        pending = {}
        before = inference_reranker_server.requests_received
        public_parent = {**parent_rerank, "reranker": reranked["reranker"]}

        def require_parent(response, label):
            code = response.status_code
            assert code == 200, (phase, label, code, pending)
            hits = response.json()["responses"][0]["hits"]
            if not has_generated_parent(hits):
                pytest.fail(
                    f"{phase} {label} missing generated parent: "
                    f"hits={len(hits['hits'])}, pending={pending}"
                )

        def public_ready():
            response = api.request_raw("POST", query_path, json=public_parent)
            if can_wait and (reason := _setup_unavailable(response)):
                pending[reason] = pending.get(reason, 0) + 1
                assert inference_reranker_server.requests_received == before, pending
                return False
            require_parent(response, "public rerank")
            return True

        if can_wait:
            assert _wait_until(public_ready, timeout=30), ("cold rerank", pending)
        else:
            public_ready()
        assert inference_reranker_server.requests_received > before
        before = inference_reranker_server.requests_received
        assert_named_vector(assert_projections(allowed=False))
        similar = {
            "query": {
                "bool": {
                    "filter": [
                        {
                            "similar": {
                                "index": "semantic",
                                "vector": [1.0, 0.0, 0.0],
                                "max_distance": 0.5,
                            }
                        }
                    ]
                }
            },
            "limit": 10,
        }
        require_parent(
            api.request_raw("POST", query_path, json=ordinary), "public ancestors"
        )
        for query in (
            search,
            semantic,
            count,
            hybrid,
            hybrid_count,
            similar,
            {**public_projection, "fields": ["body", "_embeddings.dense"]},
            *nested,
            *aggregated,
            reranked,
            *sparse_queries,
            *({**q, "count": True} for q in sparse_queries),
        ):
            response = api.request_raw("POST", query_path, json=query)
            _assert_query_withheld(response, ('"generated"', "Protected vector input"))

        assert inference_reranker_server.requests_received == before

    def assert_search_allowed():
        vector_observations.clear()
        vector_hits = _wait_until(complete_ranking, timeout=30)
        assert vector_hits, (
            vector_observations,
            _projection_status(api, "vector_outputs", "semantic"),
        )
        statement = _statement(api, "vector_outputs", "generated", "brief") or ""
        assert "Protected vector input" in statement
        assert statement.startswith(generated_marker)
        if isinstance(api, _EncryptedArtifactApi):
            api.markers.add(generated_marker.encode())
        public_fields = assert_projections(allowed=True)
        assert vector_ready(semantic), api.post(query_path, semantic)
        for query in sparse_queries:
            ranked_sparse = _wait_until(lambda: vector_ready(query), timeout=20)
            assert ranked_sparse, (
                api.get("/tables/vector_outputs/indexes/lexical"),
                api.post(query_path, query),
            )
            if query is combined_vectors:
                scores = {
                    index
                    for hit in ranked_sparse["hits"]
                    for index in hit.get("_index_scores", {})
                }
                assert {"lexical", "public_vectors"} <= scores, ranked_sparse
            total = api.post(query_path, {**query, "count": True})["responses"][0][
                "hits"
            ]
            assert total["hits"] == [] and total["total"]["value"] > 0, total
        assert_named_vector(public_fields)
        for query in aggregated:
            result = api.post(query_path, query)["responses"][0]
            buckets = result["aggregations"]["owners"].get("buckets", [])
            assert len(buckets) == 1, (query, result["aggregations"])
            assert buckets[0]["key"] == "generated" and buckets[0]["doc_count"] > 0, (
                buckets
            )
        before = inference_reranker_server.requests_received
        reranked_result = api.post(query_path, reranked)["responses"][0]
        assert reranked_result["profile"]["reranker"]["documents_reranked"] > 0, (
            reranked_result
        )
        assert inference_reranker_server.requests_received > before
        hybrid_hits = vector_ready(hybrid)
        assert hybrid_hits, api.post(query_path, hybrid)
        combined_count = api.post(query_path, hybrid_count)["responses"][0]["hits"]
        assert any(
            "public" in fragment["text"]
            for hit in hybrid_hits["hits"]
            for fragment in hit.get("_highlights", {}).get("body", [])
        ), hybrid_hits
        assert any("semantic" in hit["_index_scores"] for hit in hybrid_hits["hits"]), (
            hybrid_hits
        )
        # Counts can return a lower bound for a union of ranked lists.
        total = combined_count["total"]
        if total["relation"] == "gte":
            assert 0 < total["value"] <= hybrid_hits["total"]["value"]
        else:
            assert total == hybrid_hits["total"]
        assert combined_count["hits"] == []
        if populated:
            # Dense publication and source grouping have separate cuts. Use
            # only public text to observe the first grouped cut. No protected
            # field, model call or revision-sensitive query is replayed here.
            before = inference_reranker_server.requests_received
            control = ranked(parent_rerank["hierarchy"])
            response = _public_projection_control(
                lambda: api.request_raw("POST", query_path, json=control),
                initial=True,
            )
            assert has_generated_parent(response.json()["responses"][0]["hits"])
            assert inference_reranker_server.requests_received == before
        for index, query in enumerate((ordinary, *nested)):
            assert vector_ready(query), (index, vector_observations)
        counted = api.post(query_path, count)
        count_hits = counted["responses"][0]["hits"]
        current = vector_ready(search)
        assert current, counted
        assert sorted(hit["_id"] for hit in current["hits"]) == sorted(
            hit["_id"] for hit in vector_hits["hits"]
        )
        assert count_hits["total"] == current["total"], (counted, current)
        assert count_hits["total"] == vector_hits["total"], (
            counted,
            vector_hits,
            current,
        )
        assert count_hits["hits"] == [], counted

    _as(api, "vector_reader", "vector_reader")
    assert_search_allowed()
    for reader in ("vector_filtered", "vector_output_only"):
        _as(api, reader, reader)
        assert_search_denied()

    # The owner warmed all indexes with an unrestricted credential. Restrict
    # just this key on the upstream table, leaving the output table public
    # to it. Neither cached owner admission nor a public candidate may grant
    # access to the derived chunks, seed export, reranker or aggregate counts.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    keys = "/auth/v1/users/vector_reader/api-keys"
    scoped = api.post(
        keys,
        {
            "name": "restricted-vector-input",
            "row_filter": {"vector_inputs": {"term": {"org": "public"}}},
        },
    )
    try:
        api.s.headers["Authorization"] = f"Bearer {scoped['encoded']}"
        assert_search_denied()
        brief = (
            "/tables/vector_outputs/documents/generated?fields=body,_artifacts.brief"
        )
        assert api.get(brief) == {"body": "public owner"}
        _as(api, "vector_reader", "vector_reader")
        assert_projections(allowed=True)
        assert vector_ready(search)
    finally:
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        api.delete(f"{keys}/{scoped['key_id']}")

    filter_path = "/auth/v1/users/vector_reader/row-filters/vector_inputs"
    # Use distinct query text to force a provider call even with a warm
    # embedding cache. A grant revision during query embedding must cut off
    # the next model before it sees any protected candidate or parent.
    embedding_query = {
        **semantic,
        "semantic_search": "protected vector revision probe",
        "full_text_search": reranked["full_text_search"],
        "aggregations": facets,
        "reranker": reranked["reranker"],
        "profile": True,
    }
    markers = (
        "Protected vector input",
        generated_marker,
        '"generated"',
    )
    _check_embedding_role_revocation(
        api,
        progressive_openai_embedder,
        inference_reranker_server,
        query_path,
        {**embedding_query, "semantic_search": "protected vector role probe"},
        markers,
        request,
    )
    fresh, blocked = _check_model_revision(
        api,
        progressive_openai_embedder,
        query_path,
        embedding_query,
        "vector_reader",
        filter_path,
        markers,
        downstream_reranker=inference_reranker_server,
    )
    assert fresh["aggregations"]["owners"]["buckets"][0]["key"] == "generated", fresh
    _check_embedding_retry_revocation(
        api,
        progressive_openai_embedder,
        inference_reranker_server,
        query_path,
        embedding_query,
        "vector_reader",
        filter_path,
        markers,
    )
    _record_revocation(request, "embedding-regrant", blocked)

    fresh, blocked = _check_model_revision(
        api,
        inference_reranker_server,
        query_path,
        reranked,
        "vector_reader",
        filter_path,
        markers,
    )
    assert fresh["aggregations"]["owners"]["buckets"][0]["key"] == "generated", fresh
    _record_revocation(request, "sparse-regrant", blocked)

    # The index, parent and reranker text are public. Only the nested
    # embedding selector binds this page to the remote source grant.
    fresh, blocked = _check_model_revision(
        api,
        inference_reranker_server,
        query_path,
        grouped,
        "vector_reader",
        filter_path,
        (*markers, '"hierarchy"', '"matches"', "public passage"),
    )
    hits = fresh["hits"]["hits"]
    assert [hit["_id"] for hit in hits] == ["generated"], fresh
    matches = hits[0]["hierarchy"]["matches"]
    assert [match["_source"]["text"] for match in matches] == ["public passage"], fresh
    _record_revocation(request, "nested-embedding", blocked)

    fresh, blocked, retry = _check_rerank_key_revocation(
        api,
        inference_reranker_server,
        query_path,
        reranked,
        "vector_reader",
        markers,
    )
    assert fresh["aggregations"]["owners"]["buckets"][0]["key"] == "generated", fresh
    _record_revocation(request, "sparse-key", blocked, retry)

    if (
        isinstance(api, _EncryptedArtifactApi)
        and num_shards == NUM_SHARDS
        and not populated
    ):
        _check_compacted_vector_roles(
            api,
            progressive_openai_embedder,
            inference_reranker_server,
            embedding_query,
            request,
        )

    # A source filter that still admits the input row permits point projection
    # but must deny index-wide queries, including counts, on the warm index.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(filter_path, {"term": {"org": "private"}})

    def matching_brief():
        response = api.request_raw(
            "GET", "/tables/vector_outputs/documents/generated?fields=_artifacts.brief"
        )
        if _setup_unavailable(response):
            return None
        assert response.status_code == 200, response.status_code
        return _statement_from_row(response.json(), "brief")

    for restart in (False, True):
        if restart:
            _restart_artifact_cluster(api)
        _as(api, "vector_reader", "vector_reader")
        statement = _wait_until(matching_brief, timeout=30)
        assert statement, ("cold" if restart else "warm", api._server.debug_logs())
        assert statement.startswith(generated_marker)
        assert "Protected vector input" in statement
        assert_search_denied(cold=restart)

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    removed = api.request_raw("DELETE", filter_path)
    assert removed.status_code in (200, 204), removed.text
    _as(api, "vector_reader", "vector_reader")
    assert_search_allowed()


def _statement_recipient(cluster, prefer_remote_from):
    # QuePaxa's committed work assignment determines who generates the
    # artifact. The API listener and metadata placement order do not.
    snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
    ranges = [
        row
        for row in snapshot["ranges"]
        if int(row["table_id"]) == cluster.table_ids["people"]
    ]
    assert ranges
    with requests.Session() as session:
        for row in ranges:
            group = int(row["group_id"])
            owner = cluster.wait_for_group_work_owner(
                session, "people", group, snapshot=snapshot
            )
            if owner != prefer_remote_from:
                break
        identity, _ = cluster.group_work_assignment(
            session, "people", group, snapshot, owner
        )

    def worker_generation():
        with requests.Session() as probe:
            current, generation = cluster.group_work_assignment(
                probe, "people", group, snapshot, owner
            )
        # Activation of context work may advance the generation on this
        # same worker. Pin its generation across the actual withdrawal.
        unchanged = current == identity
        assert unchanged, "statement recipient changed"
        return generation

    prefix = (row["start_key"] or "0000") + "-person:"
    assert row["end_key"] is None or prefix + "withdrawn" < row["end_key"]
    return owner, prefix, worker_generation


def _statement_projection(value, expected_key):
    # EchoGenerator preserves the producer input. Parse the final context
    # block so a title repeated inside a summary cannot hide a dropped field.
    source = json.loads(value.rsplit("\n", 1)[-1])["context"]["orgs"]
    assert source["count"] == len(source["members"]) == 1
    member = source["members"][0]
    matches = member["key"] == expected_key
    assert matches, "statement hydrated another source row"
    return member["value"]


def _withheld_statement_manifest(owner_url: str, key: str, name: str) -> dict | None:
    # The private dependency report retains the publication even when the
    # projection reader cannot qualify it for release.
    result = _artifact_owner_read(
        owner_url, {"op": "artifact_dependency_evidence", "key": key, "names": [name]}
    )
    if result is None or not result["report"]["versions"]:
        return None
    report = result["report"]
    manifest = report["versions"][0]
    fresh = report["freshness"]
    assert manifest["version"] == fresh["version"] > 0, name
    assert manifest["generation"] == fresh["published_generation"] > 0, name
    assert manifest["input_fingerprint"] == fresh["input_fingerprint"], name
    assert manifest["output_digest"].startswith("sha256:"), name
    evidence = _artifact_projection_evidence(owner_url, key, name)
    if evidence is None:
        return None
    assert set(evidence) == {"unavailable"}, name
    return manifest


def _check_statement_publications(
    api,
    key,
    expected_key,
    expected,
    people_id,
    orgs_id,
    memberships_id,
    generator,
    start,
):
    # A complete document source can still be served, including after restart.
    summary = _wait_until(
        _statement_containing(
            api, "orgs", expected_key, "summary", f"Captured {expected}"
        )
    )
    assert summary, "expected an authorized upstream publication"
    generated = {"_artifacts.summary.statement": summary}
    projections = {
        "org_sql_generated": {**generated, "profile.badge": f"Stored {expected}"},
        "org_cypher_generated": generated,
    }
    owner = _artifact_owner_url(api, people_id, key)
    # Read a current graph identity independently of the stored publication.
    graph = api.post("/graphs/org_graph/query", {"query": "RETURN 1"})
    orgs = int(orgs_id).to_bytes(8, "big")
    markers = {}
    for name in ("org_sql", "org_sql_membership", "org_cypher"):
        manifest = _wait_until(
            lambda name=name: _artifact_publication_manifest(owner, key, name),
            timeout=60,
        )
        assert manifest is not None, name
        inherited = set(manifest["inherited_source_table_ids"])
        corpus = f"srv:{orgs_id}"
        assert corpus in inherited and len(inherited) == 2, name
        (marker,) = inherited - {corpus}
        assert marker.startswith("statement:v1:"), name
        payload = marker.removeprefix("statement:v1:")
        frame = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        assert base64.urlsafe_b64encode(frame).rstrip(b"=").decode() == payload, name
        if name == "org_cypher":
            assert frame[:9] == orgs + b"\x02", name
            assert int.from_bytes(frame[9:17], "big") == int(graph["graph_incarnation"])
            assert int.from_bytes(frame[17:25], "big") == int(graph["graph_revision"])
            assert any(frame[25:57]), "missing graph binding digest"
            assert frame[57:] == b"\x01" + orgs + b"org_graph", name
        else:
            selector = orgs_id if name == "org_sql" else memberships_id
            assert frame == orgs + b"\x01" + int(selector).to_bytes(8, "big"), name
        assert "inherited_rows" not in manifest, name
        markers[name] = marker

    for name, projection in projections.items():
        manifest = _wait_until(
            lambda name=name: _withheld_statement_manifest(owner, key, name),
            timeout=60,
        )
        assert manifest is not None, name
        # The selector evidence does not grant a generated projection.
        inherited = set(manifest["inherited_source_table_ids"])
        assert {
            "restore:inherited",
            f"srv:{memberships_id}",
            f"srv:{orgs_id}",
            markers[name.removesuffix("_generated")],
        } <= inherited, name
        assert "inherited_rows" not in manifest, name
        # Match the owner's ConsumedInput.revision to the exact projection
        # expected at the provider. The two statements use the same row key.
        digest = hashlib.sha256()
        canonical = json.dumps(projection, sort_keys=True, separators=(",", ":"))
        for part in (expected_key.encode(), canonical.encode()):
            digest.update(len(part).to_bytes(8, "little"))
            digest.update(part)
        (source,) = manifest["inputs"]
        bound = (
            source["key"] == expected_key
            and source["revision"] == f"sha256:{digest.hexdigest()}"
        )
        assert bound, name

    with generator.lock:
        prompts = generator.inputs[start:]
    seen = set()
    for prompt in prompts:
        if prompt.partition("\n")[0] != key:
            continue
        projection = _statement_projection(prompt, expected_key)
        if projection == {"title": expected}:
            continue
        for name, fields in projections.items():
            if projection == fields:
                seen.add(name)
                break
        else:
            pytest.fail("statement provider received an undeclared projection")
    assert seen == projections.keys()


def _statement_on_listeners(listeners, key, language, expected_key, expected, denied):
    # One deadline per language, including followers. A listener that serves
    # the row but cannot prove the artifact must never satisfy this check.
    pending = dict(enumerate(listeners))
    artifact = f"org_{language}"
    path = (
        f"/tables/people/documents/{key}?fields=body,_artifacts.{artifact},"
        "_artifacts.org_sql_generated,_artifacts.org_cypher_generated"
        "&consistency=read_index"
    )

    def ready():
        for voter, listener in list(pending.items()):
            response = listener.request_raw(
                "GET", path, timeout=10, allow_redirects=False
            )
            if _setup_unavailable(response) == "storage_read_temporarily_unavailable":
                continue
            assert response.status_code == 200, (language, voter, response.status_code)
            row = response.json()
            # Both generated publications exist at the owner. Their incomplete
            # audience must suppress only those values on every listener.
            assert row["body"] == key, voter
            names = set(row.get("_artifacts", {}))
            assert names <= {artifact}, (language, voter)
            if artifact not in names:
                continue
            value = _statement_from_row(row, artifact)
            permitted = (
                isinstance(value, str)
                and expected in value
                and denied not in value
                and "Beta" not in value
            )
            assert permitted, (language, voter)
            exact = _statement_projection(value, expected_key) == {"title": expected}
            assert exact, (language, voter)
            del pending[voter]
        return not pending

    return ready, pending


def _statement_readers(listeners):
    # Auth state is local to each listener. Reuse its credentials across the
    # restart so a cold read cannot switch to the issuing user's authority.
    readers = []
    root = [("people", "read")]
    hydrated = root + [("orgs", "read")]
    selectors = [("memberships", "read"), ("org_graph", "read", "graph")]
    for voter, listener in enumerate(listeners):
        limited = f"statement_limited_{voter}"
        missing = f"statement_unhydrated_{voter}"
        reader = f"statement_reader_{voter}"
        _create_user(listener, limited, hydrated)
        _create_user(listener, missing, root + selectors)
        _create_user(listener, reader, hydrated + selectors)
        token = listener.post(f"/auth/v1/users/{reader}/api-keys", {"name": "audience"})
        readers.append(
            (
                listener,
                reader,
                _basic_auth(limited, limited),
                _basic_auth(missing, missing),
                f"Bearer {token['encoded']}",
            )
        )
    return readers


def _check_statement_readers(readers, key, expected_key, expected):
    # An authorized primary row and the org_sql control stay readable when
    # one of the *other* selectors loses a grant. Both generated projections
    # exist on the owner, but must stay absent even for the broadest reader.
    path = (
        f"/tables/people/documents/{key}?fields=body,_artifacts&consistency=read_index"
    )
    all_primary = {"org_sql", "org_cypher", "org_sql_membership"}
    for voter, (listener, reader, limited, missing, bearer) in enumerate(readers):

        def get(target, credential, stage):
            def read():
                response = listener.request_raw(
                    "GET",
                    target,
                    headers={"Authorization": credential},
                    allow_redirects=False,
                    timeout=10,
                )
                if (
                    _setup_unavailable(response)
                    == "storage_read_temporarily_unavailable"
                ):
                    return None
                assert response.status_code == 200, (
                    voter,
                    stage,
                    response.status_code,
                    round(response.elapsed.total_seconds(), 3),
                    "deadline" if b"deadline exceeded" in response.content else "other",
                )
                return response.json()

            row = _wait_until(read, timeout=30)
            assert row is not None, (voter, stage, "read unavailable")
            return row

        def visible(stage, credential, allowed):
            row = get(path, credential, stage)
            assert row["body"] == key, (voter, stage, "root")
            names = set(row.get("_artifacts", {}))
            assert names == allowed, (voter, stage, names, allowed)
            for artifact in names:
                value = _statement_from_row(row, artifact)
                assert isinstance(value, str), (voter, stage, artifact)
                matches = _statement_projection(value, expected_key) == {
                    "title": expected
                }
                assert matches, (voter, stage, artifact)

        visible("hydration only", limited, {"org_sql"})
        visible("selectors only", missing, set())
        visible("both selectors", bearer, all_primary)
        permissions = f"/auth/v1/users/{reader}/permissions"
        for resource, kind, removed in (
            ("org_graph", "graph", "org_cypher"),
            ("memberships", "table", "org_sql_membership"),
        ):
            revoked = listener.request_raw(
                "DELETE", f"{permissions}?resource={resource}&resourceType={kind}"
            )
            assert revoked.status_code == 204, (voter, resource, revoked.status_code)
            visible(f"revoked {kind}", bearer, all_primary - {removed})
            listener.post(
                permissions,
                {"resource": resource, "resource_type": kind, "type": "read"},
            )
            visible(f"restored {kind}", bearer, all_primary)

        # Every member matches. Visible rows still cannot prove that a
        # restricted reader may observe the result of a corpus-wide SELECT.
        policy = f"/auth/v1/users/{reader}/row-filters/memberships"
        listener.put(policy, {"term": {"active": True}})
        row = get(
            f"/tables/memberships/documents/{expected_key}?fields=active",
            bearer,
            "matching member",
        )
        assert row["active"] is True, voter
        visible("matching filter", bearer, all_primary - {"org_sql_membership"})
        unfiltered = listener.request_raw("DELETE", policy)
        assert unfiltered.status_code in (200, 204), (voter, unfiltered.status_code)
        visible("filter removed", bearer, all_primary)


def _check_statement_artifact_withdrawal(
    api, issuer, key, worker, recipient, generator
):
    # The graph and its primary rows remain readable. Only the producer of
    # the requested generated field loses visibility of its consumed row.
    issuer.put(
        "/auth/v1/users/writer/row-filters/memberships", {"term": {"active": False}}
    )
    bearer = {"Authorization": f"Bearer {key['encoded']}"}
    path = "/documents/org:alpha:silver"
    primary = issuer.request_raw(
        "GET", f"/tables/orgs{path}?fields=title", headers=bearer
    )
    assert primary.status_code == 200 and primary.json()["title"] == "Alpha Silver"
    denied = issuer.request_raw("GET", f"/tables/memberships{path}", headers=bearer)
    assert denied.status_code == 404
    if isinstance(api, _ReplicatedArtifactApi):
        log = api._server.data_log_paths[worker]
        reason = (
            "Forbidden"
            if issuer.url == api._server.data_api_urls[worker]
            else "StoredDestinationAuthorizationRevoked"
        )
    else:
        log = api._server._server.data_log_path
        reason = "Forbidden"
    offset = log.stat().st_size
    required = {
        (
            f"context source capture deferred artifact=org_{language}_generated "
            f"doc_key_bytes={len(recipient.encode())}: {reason}"
        ).encode()
        for language in ("sql", "cypher")
    }
    api.batch_write(
        "people",
        {"inserts": {recipient: {"body": recipient}}, "sync_level": "write"},
    )

    def refused():
        with log.open("rb") as stream:
            stream.seek(offset)
            for line in stream:
                for expected in tuple(required):
                    if line.rstrip().endswith(expected):
                        required.remove(expected)
        return not required

    assert _wait_until(refused, timeout=30), required
    row = api.get(
        f"/tables/people/documents/{recipient}"
        "?fields=body,_artifacts.org_sql_generated,_artifacts.org_cypher_generated"
        "&consistency=read_index"
    )
    assert row["body"] == recipient
    assert not row.get("_artifacts")
    assert not any(
        "Captured" in prompt
        for prompt in generator.inputs
        if prompt.partition("\n")[0] == recipient
    )
    assert not generator.errors


def _check_statement_key_withdrawal(
    api, issuer, key, worker, recipient, generator, listeners, statements
):
    # The same source remains readable as the writer. Only the credential
    # sealed into the statements is revoked.
    source = "/tables/orgs/documents/org:alpha:silver"
    bearer = {"Authorization": f"Bearer {key['encoded']}"}
    allowed = issuer.request_raw("GET", source, headers=bearer, timeout=10)
    assert allowed.status_code == 200 and allowed.json()["title"] == "Alpha Silver"
    issuer.delete(f"/auth/v1/users/writer/api-keys/{key['key_id']}")
    revoked = issuer.request_raw("GET", source, headers=bearer, timeout=10)
    assert revoked.status_code == 401
    writer = issuer.request_raw(
        "GET",
        source,
        headers={"Authorization": _basic_auth("writer", "writer")},
        timeout=10,
    )
    assert writer.status_code == 200 and writer.json()["title"] == "Alpha Silver"

    # Require a new, explicit refusal from each producer on this worker.
    # Only this fresh row has this key length. A missing worker or an
    # unrelated failure cannot satisfy the check by timing out.
    log = api._server.data_log_paths[worker]
    offset = log.stat().st_size
    required = {
        (
            f"context source capture deferred artifact=org_{language} "
            f"doc_key_bytes={len(recipient.encode())}: StoredDestinationAuthorizationRevoked"
        ).encode()
        for language in statements
    }
    api.batch_write(
        "people",
        {"inserts": {recipient: {"body": recipient}}, "sync_level": "write"},
    )

    observed = set()

    def all_refused():
        api._server.assert_processes_alive()
        assert not generator.errors
        assert generator.calls_for(recipient) == 0
        with log.open("rb") as stream:
            stream.seek(offset)
            for line in stream:
                for refusal in required:
                    if line.rstrip().endswith(refusal):
                        observed.add(refusal)
        return observed == required

    assert _wait_until(all_refused, timeout=15), required - observed
    for voter, listener in enumerate(listeners):
        response = listener.request_raw(
            "GET",
            f"/tables/people/documents/{recipient}?fields=body,_artifacts&consistency=read_index",
            timeout=10,
            allow_redirects=False,
        )
        assert response.status_code == 200, (voter, response.status_code)
        row = response.json()
        assert row["body"] == recipient, voter
        assert not row.get("_artifacts"), voter
    assert generator.calls_for(recipient) == 0 and not generator.errors


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("shards", [1, NUM_SHARDS])
@_replicated_artifact_backends
def test_statement_producer_uses_current_owner_and_api_key_filters(
    request,
    shards,
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for table in ("orgs", "people"):
        _ProjectionTable(api, table, shards, populated=False)
    _ProjectionTable(api, "memberships", 1, populated=False)
    orgs = {
        f"org:{org}:{tier}": {
            "org": org,
            "tier": tier,
            "title": f"{org.title()} {tier.title()}",
            "body": f"summary {org} {tier}",
            "membership": f"org:{org}:{tier}",
            # Keep the input large enough for selective path hydration.
            # Only the badge is granted alongside the generated subfield.
            "profile": {
                "badge": f"Stored {org.title()} {tier.title()}",
                "embedding": [0.125, 0.5, -0.625] * 12,
            },
        }
        for org in ("alpha", "beta")
        for tier in ("gold", "silver")
    }
    # The membership relation has no row restrictions. Its keys alone
    # cannot authorize the corresponding primary rows of orgs.
    api.batch_write(
        "memberships",
        {
            "inserts": {
                name: {"active": True, "title": f"Captured {org['title']}"}
                for name, org in orgs.items()
            },
            "sync_level": "full_index",
        },
    )
    api.put(
        "/tables/orgs/artifacts/summary/enrichment",
        _enrichment(
            echo_generator,
            {
                "member": {
                    "document": {"table": "memberships", "key_from": "/membership"},
                    "fields": ["title"],
                    "required": True,
                }
            },
        ),
    )
    api.batch_write("orgs", {"inserts": orgs, "sync_level": "enrichments"})
    for org_id, org in orgs.items():
        assert _wait_until(
            _statement_containing(
                api, "orgs", org_id, "summary", f"Captured {org['title']}"
            ),
            timeout=30,
        )
    api.post(
        "/graphs/org_graph",
        {"labels": [{"name": "Org", "table": "orgs"}], "relationships": []},
    )
    issuer = api
    prefix = "person:"
    if isinstance(api, _ReplicatedArtifactApi):
        cluster = api._server
        worker, prefix, worker_generation = _statement_recipient(cluster, 0)
        # Prefer the normal gateway. If it owns every range, issue from
        # another listener instead of disturbing the cluster to force a move.
        issuer_index = 0 if worker != 0 else 1
        if issuer_index != 0:
            issuer = AuthApi(cluster.data_api_urls[issuer_index], cluster)
            request.addfinalizer(issuer.s.close)
            _as(issuer, "admin", AUTH_BOOTSTRAP_PASSWORD)
        assert issuer.url != cluster.data_api_urls[worker]
    _create_user(
        issuer,
        "writer",
        [
            ("people", "admin"),
            ("orgs", "read"),
            ("memberships", "read"),
            ("org_graph", "read", "graph"),
        ],
    )
    policy = "/auth/v1/users/writer/row-filters/orgs"
    issuer.put(policy, {"term": {"tier": "gold"}})
    key = issuer.post(
        "/auth/v1/users/writer/api-keys",
        {
            "name": "statement-reader",
            "row_filter": {"orgs": {"term": {"org": "alpha"}}},
        },
    )
    issuer.s.headers["Authorization"] = f"Bearer {key['encoded']}"
    statements = {
        "sql": {"sql": {"statement": "SELECT _id FROM orgs ORDER BY _id"}},
        "cypher": {"cypher": {"graph": "org_graph", "query": "MATCH (o:Org) RETURN o"}},
        "sql_membership": {
            "sql": {"statement": "SELECT _id FROM memberships ORDER BY _id"},
            # When only silver is visible, the first membership key is hidden.
            "limit": 1,
        },
    }
    for language in ("sql", "cypher"):
        statements[f"{language}_generated"] = statements[language]
    for name, statement in statements.items():
        language = "sql" if "sql" in statement else "cypher"
        fields = (
            ["_artifacts.summary.statement"]
            if name.endswith("_generated")
            else ["title"]
        )
        if name == "sql_generated":
            # Deliberately submit the mixed projection in noncanonical order.
            fields.insert(0, "profile.badge")
        source = {"query": {"table": "orgs", **statement}, "fields": fields}
        registered = issuer.put(
            f"/tables/people/artifacts/org_{name}/enrichment",
            _enrichment(echo_generator, {"orgs": source}),
        )
        assert registered["context_sources"]["orgs"]["reason"] == language

    _as(issuer, "admin", AUTH_BOOTSTRAP_PASSWORD)
    if isinstance(api, _ReplicatedArtifactApi):
        remote = AuthApi(cluster.data_api_urls[worker], cluster)
        with remote.s:
            _as(remote, "admin", AUTH_BOOTSTRAP_PASSWORD)
            absent = remote.request_raw("GET", "/auth/v1/users/writer", timeout=10)
        assert absent.status_code == 404

    listeners = [api]
    if isinstance(api, _ReplicatedArtifactApi):
        assert len(cluster.data_api_urls) == len(set(cluster.data_api_urls)) == 3
        for url in cluster.data_api_urls[1:]:
            listener = AuthApi(url, cluster)
            request.addfinalizer(listener.s.close)
            _as(listener, "admin", AUTH_BOOTSTRAP_PASSWORD)
            listeners.append(listener)

    people_id = api.get("/tables/people")["table_id"]
    orgs_id = api.get("/tables/orgs")["table_id"]
    memberships_id = api.get("/tables/memberships")["table_id"]
    readers = _statement_readers(listeners)

    def check(key, expected, denied):
        start = len(echo_generator.inputs)
        api.batch_write(
            "people",
            {"inserts": {key: {"body": key}}, "sync_level": "enrichments"},
        )
        expected_key = next(k for k, row in orgs.items() if row["title"] == expected)
        _check_statement_publications(
            api,
            key,
            expected_key,
            expected,
            people_id,
            orgs_id,
            memberships_id,
            echo_generator,
            start,
        )
        for language in ("sql", "cypher", "sql_membership"):
            ready, pending = _statement_on_listeners(
                listeners, key, language, expected_key, expected, denied
            )
            if _wait_until(ready, timeout=60):
                continue
            # Summarize the read and generation stage without including source data.
            observed = {}
            listener = next(iter(pending.values()))
            for name in statements:
                row = listener.request_raw(
                    "GET",
                    f"/tables/people/documents/{key}?fields=_artifacts.org_{name}",
                    timeout=10,
                )
                value = (
                    _statement_from_row(row.json(), f"org_{name}")
                    if row.status_code == 200
                    else None
                )
                observed[name] = (
                    row.status_code,
                    value is not None,
                    expected in (value or ""),
                )
            invoked = echo_generator.calls_for(key)
            prompts = echo_generator.inputs[start:]
            matched = sum(expected in item for item in prompts)
            forbidden = sum(denied in item or "Beta" in item for item in prompts)
            workers = []
            if isinstance(api, _ReplicatedArtifactApi):
                worker_generation()
                workers = [
                    _worker_error_counts(path) for path in cluster.data_log_paths
                ]
            pytest.fail(
                f"statement publication {language} timed out, pending listeners={sorted(pending)}, {observed=}, "
                f"{invoked=}, {matched=}, {forbidden=}, {workers=}"
            )
        for prompt in echo_generator.inputs[start:]:
            assert denied not in prompt and "Beta" not in prompt
        assert not echo_generator.errors
        _check_statement_readers(readers, key, expected_key, expected)

    check(prefix + "1", "Alpha Gold", "Alpha Silver")
    if isinstance(api, _ReplicatedArtifactApi):
        worker_generation()
    issuer.put(policy, {"term": {"tier": "silver"}})
    _restart_artifact_cluster(api)
    if isinstance(api, _ReplicatedArtifactApi):
        worker, prefix, worker_generation = _statement_recipient(cluster, issuer_index)
    check(prefix + "2", "Alpha Silver", "Alpha Gold")
    _check_statement_artifact_withdrawal(
        api,
        issuer,
        key,
        worker if isinstance(api, _ReplicatedArtifactApi) else None,
        prefix + "projection",
        echo_generator,
    )
    if isinstance(api, _ReplicatedArtifactApi):
        generation = worker_generation()
        _check_statement_key_withdrawal(
            api,
            issuer,
            key,
            worker,
            prefix + "withdrawn",
            echo_generator,
            listeners,
            statements,
        )
        assert worker_generation() == generation
        request.node.user_properties.append(
            ("quepaxa_statement_grants", "remote-warm-current-cold-both-revoked")
        )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("selector", ["table", "graph"])
def test_statement_selector_grants_follow_downstream_full_text(
    request,
    selector,
    stateful_auth_api: AuthApi,  # noqa: F811
    echo_generator,  # noqa: F811
):
    _check_statement_selector_reads(
        request, stateful_auth_api, echo_generator, selector
    )


@pytest.fixture
def _statement_policy_credentials(monkeypatch):
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secrets.token_hex(32))
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", "statement-policy-e2e")


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.usefixtures("_statement_policy_credentials")
def test_statement_selector_native_policy_rechecks_published_membership(
    request,
    stateful_auth_api: AuthApi,  # noqa: F811
    echo_generator,  # noqa: F811
):
    _check_statement_selector_reads(
        request, stateful_auth_api, echo_generator, "table", native_policy=True
    )


def _check_statement_selector_reads(
    request, api, generator, selector, *, native_policy=False
):
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for table in ("orgs", "notes"):
        _ProjectionTable(api, table, 1, populated=False)
    reports = _ProjectionTable(api, "reports", 1, populated=False)
    marker = "celadon archive"
    api.batch_write(
        "orgs",
        {"inserts": {"org": {"title": marker}}, "sync_level": "full_index"},
    )
    if selector == "table":
        resource = "memberships"
        if native_policy:
            schema = {
                "storage_mode": "document",
                "default_type": "row",
                "document_schemas": {
                    "row": {
                        "schema": {
                            "type": "object",
                            "properties": {"tenant": {"type": "keyword"}},
                            "required": ["tenant"],
                            "additionalProperties": False,
                        }
                    }
                },
            }
            api.create_table(resource, {"num_shards": 1, "schema": schema})
        else:
            _ProjectionTable(api, resource, 1, populated=False)
        membership = {"tenant": "hidden"} if native_policy else {"active": True}
        api.batch_write(
            resource,
            {"inserts": {"org": membership}, "sync_level": "full_index"},
        )
        statement = {"sql": {"statement": "SELECT _id FROM memberships ORDER BY _id"}}
    else:
        resource = "org_graph"
        api.post(
            f"/graphs/{resource}",
            {"labels": [{"name": "Org", "table": "orgs"}], "relationships": []},
        )
        statement = {"cypher": {"graph": resource, "query": "MATCH (o:Org) RETURN o"}}
    api.put(
        "/tables/notes/artifacts/brief/enrichment",
        _enrichment(
            generator,
            {"org": {"query": {"table": "orgs", **statement}, "fields": ["title"]}},
        ),
    )
    api.batch_write(
        "notes",
        {"inserts": {"note": {"body": "public note"}}, "sync_level": "enrichments"},
    )
    assert _wait_until(_statement_containing(api, "notes", "note", "brief", marker))
    # The report knows only the note key. Its generated input carries the
    # selector grant even though the report itself runs no statement.
    api.put(
        "/tables/reports/artifacts/digest/enrichment",
        _enrichment(
            generator,
            {
                "brief": {
                    "document": {"table": "notes", "key_from": "/note"},
                    "fields": ["_artifacts.brief"],
                    "required": True,
                }
            },
        ),
    )
    reports.create_index(
        "digest_search",
        {
            "type": "full_text",
            "sources": [{"artifact": "digest", "field": "statement"}],
        },
    )
    api.batch_write(
        "reports",
        {
            "inserts": {"report": {"body": "public report", "note": "note"}},
            "sync_level": "enrichments",
        },
    )
    assert _wait_until(
        _statement_containing(api, "reports", "report", "digest", marker)
    )

    def publication(table, key, artifact):
        owner = _artifact_owner_url(api, api.get(f"/tables/{table}")["table_id"], key)
        manifest = _wait_until(
            lambda: _artifact_publication_manifest(owner, key, artifact)
        )
        assert manifest is not None, table
        inherited = manifest["inherited_source_table_ids"]
        assert "restore:inherited" not in inherited
        (evidence,) = [item for item in inherited if item.startswith("statement:v1:")]
        return evidence, manifest

    note = ("notes", "note", "brief")
    report = ("reports", "report", "digest")
    original = {item: publication(*item) for item in (note, report)}
    assert original[note][0] == original[report][0]

    reader = "report_reader"
    _create_user(
        api,
        reader,
        [
            ("reports", "read"),
            ("notes", "read"),
            ("orgs", "read"),
            (resource, "read", selector),
        ],
    )
    auth = {"Authorization": _basic_auth(reader, reader)}
    path = "/tables/reports/query"
    search = {
        "full_text_index": "digest_search",
        "full_text_search": {"field": "statement", "match": "celadon"},
        "highlight": {"fields": ["statement"]},
        "limit": 1,
    }
    count = {**search, "count": True, "limit": 0}

    def indexed():
        response = api.request_raw("POST", path, headers=auth, json=search)
        if _setup_unavailable(response):
            return None
        assert response.status_code == 200, (selector, response.status_code)
        result = response.json()
        return response if result["responses"][0]["hits"]["hits"] else None

    def check(allowed, step):
        response = api.request_raw(
            "GET",
            "/tables/reports/documents/report?fields=body,_artifacts",
            headers=auth,
        )
        assert response.status_code == 200, (selector, response.status_code)
        report = response.json()
        assert report["body"] == "public report"
        if allowed:
            value = _statement_from_row(report, "digest")
            assert isinstance(value, str) and marker in value, selector
            ranked = _wait_until(indexed)
            assert ranked is not None, selector
            _assert_artifact_highlight(ranked.json(), "report", "digest", "archive")
            counted = api.request_raw("POST", path, headers=auth, json=count)
            assert counted.status_code == 200, (selector, counted.status_code)
            assert counted.json()["responses"][0]["hits"]["total"]["value"] == 1
            _record_revocation(request, step, response, ranked, counted)
            return
        assert "digest" not in report.get("_artifacts", {})
        assert marker not in response.text and "statement:v1:" not in response.text
        withheld = []
        for query in (search, count):
            denied = api.request_raw("POST", path, headers=auth, json=query)
            _assert_query_withheld(denied, (marker, "af1:asset:", "public report"))
            withheld.append(denied)
        _record_revocation(request, step, response, *withheld)

    def check_transition(visible, serving_policy=None):
        phase = "restored" if visible else "withdrawn"
        for cold in (False, True):
            if cold:
                _restart_artifact_cluster(api)
            if serving_policy is not None:
                assert _wait_until(lambda: serving_policy(visible), timeout=60)
            for item, retained in original.items():
                assert publication(*item) == retained, item
            step = f"selector-cold-{phase}" if cold else f"selector-{phase}"
            check(visible, step)

    check(True, "selector-initial")
    # Both restarts must serve the original publication and index with the
    # generator offline. A fresh run could mask a lost selector dependency.
    generator.stop()
    if native_policy:
        # Confirm the selector owner's serving policy independently. Neither
        # the reader's permissions nor the stored selector change here.
        def membership_visible(visible):
            response = api.request_raw(
                "GET",
                "/tables/memberships/documents/org?consistency=read_index",
                headers=auth,
            )
            if response.status_code in (403, 409, 503):
                return False
            assert response.status_code in (200, 404), response.status_code
            if response.status_code == 200:
                assert response.json()["tenant"] == "hidden"
            return response.status_code == (200 if visible else 404)

        assert _wait_until(lambda: membership_visible(True))
        api.post(
            "/sql",
            {
                "statement": "CREATE POLICY visible ON memberships "
                "USING (tenant = 'visible') WITH CHECK (tenant = 'visible')"
            },
        )
        for action, visible in (("ENABLE", False), ("DISABLE", True)):
            api.post(
                "/sql",
                {"statement": f"ALTER TABLE memberships {action} ROW LEVEL SECURITY"},
            )
            check_transition(visible, membership_visible)
        assert not generator.errors
        return
    permissions = f"/auth/v1/users/{reader}/permissions"
    api.delete(f"{permissions}?resource={resource}&resourceType={selector}")
    check_transition(False)
    api.post(
        permissions, {"resource": resource, "resource_type": selector, "type": "read"}
    )
    check_transition(True)
    assert not generator.errors


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-raft", "encrypted-quepaxa"], indirect=True
)
def test_encrypted_write_during_producer_backfill(
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811
    monkeypatch,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("orgs", {"num_shards": 1})
    api.create_table("people", {"num_shards": NUM_SHARDS})
    _create_user(api, "reader", [("people", "read")])
    marker = "Protected backfill context"
    api.batch_write(
        "orgs", {"inserts": {"org": {"title": marker}}, "sync_level": "full_index"}
    )
    old = {"body": "initial person", "ref": "org"}
    new = {"body": "incoming person", "ref": "org"}
    api.batch_write(
        "people", {"inserts": {"person_old": old}, "sync_level": "full_index"}
    )

    table_id = api.get("/tables/people")["table_id"]
    assert _artifact_owner_url(api, table_id, "person_old") == _artifact_owner_url(
        api, table_id, "person_new"
    )
    started = threading.Event()
    release = threading.Event()
    reply = echo_generator.reply

    def pause_backfill(body):
        response = reply(body)
        if old["body"].encode() in response:
            started.set()
            assert release.wait(45), "foreground write stalled during backfill"
        return response

    monkeypatch.setattr(echo_generator, "reply", pause_backfill)
    try:
        api.put(
            "/tables/people/artifacts/brief/enrichment",
            _enrichment(
                echo_generator,
                {
                    "org": {
                        "document": {"table": "orgs", "key_from": "/ref"},
                        "fields": ["title"],
                    }
                },
            ),
        )
        assert started.wait(30), echo_generator.errors
        api.batch_write("people", {"inserts": {"person_new": new}})
        assert api.lookup_key("people", "person_new")["body"] == new["body"]
    finally:
        release.set()

    def check():
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        for key, row in (("person_old", old), ("person_new", new)):
            assert _wait_until(
                _statement_containing(api, "people", key, "brief", row["body"], marker),
                timeout=60,
            ), echo_generator.errors
        assert not echo_generator.errors
        _as(api, "reader", "reader")
        for key, row in (("person_old", old), ("person_new", new)):
            result = api.get(f"/tables/people/documents/{key}?fields=body,_artifacts")
            assert result["body"] == row["body"]
            assert "brief" not in result.get("_artifacts", {})
            assert marker not in str(result)

    check()
    _restart_artifact_cluster(api)
    check()


def _backfill_dependencies(owner, key, name):
    """Inspect registration and publication counters only after the read failed."""
    try:
        result = _artifact_owner_read(
            owner, {"op": "dependencies", "key": key, "names": [name]}
        )
    except (requests.RequestException, AssertionError, ValueError):
        return {"state": "unavailable"}
    if not isinstance(result, dict) or not isinstance(result.get("report"), dict):
        return {"state": "unavailable"}
    report = result["report"]
    status = {
        k: result[k]
        for k in ("inbox_pending", "has_row_evidence")
        if type(result.get(k)) is bool
    }
    if "freshness" in report and report["freshness"] is None:
        return status | {"state": "unregistered"}
    fresh = report.get("freshness")
    if not isinstance(fresh, dict):
        return status | {"state": "unavailable"}
    state = fresh.get("state")
    status["state"] = (
        state
        if state in ("current", "unverified", "pending", "stale", "failed")
        else "unknown"
    )
    rebuild = fresh.get("rebuild")
    if isinstance(rebuild, dict) and rebuild.get("state") in (
        "queued",
        "manual",
        "idle",
        "failed",
    ):
        status["rebuild"] = rebuild["state"]
    for field in ("version", "generation", "published_generation", "subscriptions"):
        value = (report if field == "subscriptions" else fresh).get(field)
        if type(value) is int and 0 <= value < 2**64:
            status[field] = value
    return status


def _check_policy_projection(api, table_id, key, name, generator):
    """Wait for a declared producer, never for authorization to change."""
    import time
    from collections import Counter

    deadline = time.monotonic() + 60
    states = Counter()
    path = f"/tables/people/documents/{quote(key, safe='')}?fields=_artifacts.{name}"

    def observe():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        response = api.request_raw("GET", path, timeout=min(30, remaining))
        if pending := _setup_unavailable(response):
            states[pending] += 1
            return None
        if response.status_code != 200:
            pytest.fail(f"{name} projection returned HTTP {response.status_code}")
        statement = _statement_from_row(response.json(), name)
        if statement is None:
            states["unpublished"] += 1
            return None
        if (
            not isinstance(statement, str)
            or "Acme Gold" not in statement
            or "Acme Silver" in statement
        ):
            pytest.fail(f"{name} violated the source row policy")
        return True

    if not _wait_until(observe, timeout=60):
        owner = _artifact_owner_url(api, table_id, key)
        progress = _publication_progress(api, owner, key, name)
        progress["dependency"] = _backfill_dependencies(owner, key, name)
        pytest.fail(
            f"{name} backfill stalled reads={dict(states)} owner_progress={progress} "
            f"provider_inputs={len(generator.inputs)} provider_errors={len(generator.errors)}"
        )
    if generator.errors or any("Acme Silver" in text for text in generator.inputs):
        pytest.fail(f"{name} generated invalid or unauthorized input")


@pytest.mark.parametrize("status", [401, 403, 404, 409, 500, 503])
def test_projection_backfill_stops_at_first_denial_or_unrecognized_error(status):
    from unittest.mock import Mock

    api = Mock()
    api.request_raw.return_value.status_code = status
    api.request_raw.return_value.json.return_value = {"message": "private-row"}
    with pytest.raises(pytest.fail.Exception, match=f"HTTP {status}") as error:
        _check_policy_projection(api, 1, "private-row", "brief", Mock())
    api.request_raw.assert_called_once()
    assert "private-row" not in str(error.value)


@pytest.mark.parametrize("mode", ["ready", "stalled", "denied-input", "denied-output"])
def test_projection_backfill_observes_only_current_authorized_publication(
    monkeypatch, mode
):
    from types import SimpleNamespace
    from unittest.mock import Mock

    private = "private-row"
    pending = Mock(status_code=503)
    pending.json.return_value = {
        "code": "storage_read_temporarily_unavailable",
        "message": "storage read temporarily unavailable",
        "retryable": True,
    }
    waiting = Mock(status_code=200)
    waiting.json.return_value = {"_artifacts": {}}
    published = Mock(status_code=200)
    content = "Acme Silver" if mode == "denied-output" else "Acme Gold"
    published.json.return_value = {
        "_artifacts": {"brief": {"value": {"statement": content + private}}}
    }
    generator = SimpleNamespace(
        inputs=["Acme Silver" + private] if mode == "denied-input" else [], errors=[]
    )
    api = Mock()
    api.request_raw.side_effect = [pending, waiting, published]

    def poll(probe, *, timeout):
        assert timeout == 60 and probe() is None and probe() is None
        return None if mode == "stalled" else probe()

    monkeypatch.setitem(globals(), "_wait_until", poll)
    monkeypatch.setitem(globals(), "_artifact_owner_url", lambda *_: private)
    monkeypatch.setitem(
        globals(), "_publication_progress", lambda *_: {"owner": "absent"}
    )
    report = {
        "inbox_pending": True,
        "has_row_evidence": private,
        "report": {
            "subscriptions": 1,
            "versions": [private],
            "freshness": {
                "state": "pending",
                "generation": 7,
                "published_generation": False,
                "version": private,
                "rebuild": {"state": "queued", "error": private},
                "reasons": [private],
            },
        },
    }
    monkeypatch.setitem(globals(), "_artifact_owner_read", lambda *_: report)
    if mode == "ready":
        _check_policy_projection(api, 1, private, "brief", generator)
        assert api.request_raw.call_count == 3
        return
    with pytest.raises(pytest.fail.Exception) as error:
        _check_policy_projection(api, 1, private, "brief", generator)
    message = str(error.value)
    assert private not in message and "Acme Silver" not in message
    if mode == "stalled":
        assert "storage_read_temporarily_unavailable" in message
        assert "unpublished" in message and "absent" in message
        assert "pending" in message and "queued" in message
        assert "generation" in message and "published_generation" not in message
    else:
        assert "stalled" not in message


@pytest.mark.e2e_resource("antfly_process")
@_replicated_artifact_backends
def test_context_sources_honor_auth_and_row_policies(
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811 - imported pytest fixtures
):
    _exercise_source_policies(derived_artifact_auth_api, echo_generator)


@pytest.mark.parametrize(
    "tenant_cluster",
    ["raft-protected", _quepaxa_case("quepaxa-protected")],
    indirect=True,
)
def test_protected_voter_artifact_policies(
    tenant_cluster,  # noqa: F811 - imported pytest fixtures
    echo_generator,  # noqa: F811
):
    # The disk-audit variants above have different deployment shapes.
    # Use three metadata and three data voters on each side here.
    _exercise_source_policies(_ReplicatedArtifactApi(tenant_cluster), echo_generator)


def _exercise_source_policies(api, generator):
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    _ProjectionTable(api, "orgs", NUM_SHARDS, populated=False)
    _ProjectionTable(api, "people", NUM_SHARDS, populated=False)
    api.batch_write(
        "orgs",
        {
            "inserts": {
                "org:gold": {"org": "acme", "tier": "gold", "title": "Acme Gold"},
                "org:silver": {"org": "acme", "tier": "silver", "title": "Acme Silver"},
            },
            "sync_level": "full_index",
        },
    )

    # The declarer may administer `people` and read `orgs`, but only the
    # gold tier of it.
    _create_user(
        api,
        "writer",
        [("people", "admin"), ("orgs", "read"), ("org_graph", "read", "graph")],
    )
    api.put("/auth/v1/users/writer/row-filters/orgs", {"term": {"tier": "gold"}})
    # A reader that sees every org but no person.
    _create_user(api, "auditor", [("people", "read"), ("orgs", "read")])
    api.put("/auth/v1/users/auditor/row-filters/people", {"term": {"org": "nobody"}})

    peers = {
        "peers": {
            "query": {
                "table": "orgs",
                "filter_query": {"field": "org", "term": {"$source": "/org"}},
            },
            "fields": ["title"],
            "max_documents": 10,
        }
    }

    # Declaring as the row-filtered user is admitted (it used to answer 403
    # whenever auth was on) and reports the live source.
    _as(api, "writer", "writer")
    registered = api.put(
        "/tables/people/artifacts/brief/enrichment",
        _enrichment(generator, peers),
    )
    assert registered["context_sources"]["peers"] == {
        "kind": "query",
        "tracking": "live",
    }, registered

    # A document source reads one row by key and cannot carry the filter:
    # refused while the declarer has a row filter on that table.
    refused = api.request_raw(
        "PUT",
        "/tables/people/artifacts/org_card/enrichment",
        json=_enrichment(
            generator,
            {
                "org": {
                    "document": {"table": "orgs", "key_from": "/org_key"},
                    "fields": ["title"],
                }
            },
        ),
    )
    assert refused.status_code == 403, refused.text

    # Background rebuilds read as the declarer: the silver org never reaches
    # the artifact, though the system itself could read it.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    people_id = api.get("/tables/people")["table_id"]
    owner_url = _artifact_owner_url(api, people_id, "person:1")
    api.batch_write(
        "people",
        {
            "inserts": {
                "person:1": {"org": "acme", "org_key": "org:gold", "body": "person one"}
            },
            "sync_level": "enrichments",
        },
    )

    _check_policy_projection(api, people_id, "person:1", "brief", generator)
    assert _artifact_row_manifest(owner_url, "person:1", "brief") is not None

    # Existing rows must gain each producer under its own declarer's policy
    # before a foreground write exercises the new layout.
    def check_backfill(name):
        _check_policy_projection(api, people_id, "person:1", name, generator)

    # A Cypher source runs as its declarer too: graph execution applies the
    # writer's row policy, so the silver org is never a member.
    api.post(
        "/graphs/org_graph",
        {"labels": [{"name": "Org", "table": "orgs"}], "relationships": []},
    )
    _as(api, "writer", "writer")
    registered = api.put(
        "/tables/people/artifacts/org_card/enrichment",
        _enrichment(
            generator,
            {
                "orgs": {
                    "query": {
                        "table": "orgs",
                        "cypher": {
                            "graph": "org_graph",
                            "query": "MATCH (o:Org) WHERE o.org = $org RETURN o",
                            "parameters": {"org": {"$source": "/org"}},
                        },
                    },
                    "fields": ["title"],
                }
            },
        ),
    )
    assert registered["context_sources"]["orgs"] == {
        "kind": "query",
        "tracking": "snapshot",
        "reason": "cypher",
    }, registered
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    check_backfill("org_card")
    api.batch_write(
        "people",
        {
            "inserts": {"person:2": {"org": "acme", "body": "person two"}},
            "sync_level": "enrichments",
        },
    )

    _check_policy_projection(api, people_id, "person:2", "org_card", generator)

    # So does a SQL source: the writer's row policy on `orgs` applies to
    # the statement, so the silver org's `_id` is never returned.
    _as(api, "writer", "writer")
    registered = api.put(
        "/tables/people/artifacts/org_rows/enrichment",
        _enrichment(
            generator,
            {
                "orgs": {
                    "query": {
                        "table": "orgs",
                        "sql": {"statement": "SELECT _id FROM orgs ORDER BY _id"},
                    },
                    "fields": ["title"],
                }
            },
        ),
    )
    assert registered["context_sources"]["orgs"]["reason"] == "sql", registered
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    check_backfill("org_rows")
    api.batch_write(
        "people",
        {
            "inserts": {"person:3": {"org": "acme", "body": "person three"}},
            "sync_level": "enrichments",
        },
    )

    _check_policy_projection(api, people_id, "person:3", "org_rows", generator)

    def current_deps():
        response = api.request_raw(
            "GET",
            "/tables/people/documents/person%3A1/artifacts/brief/dependencies"
            "?freshness=require_current&wait_timeout_ms=5000",
        )
        assert response.status_code in (200, 409), response.text
        return response.json() if response.status_code == 200 else None

    # Wait for the freshness barrier with unrestricted source visibility.
    # An in-flight query invalidation can have only table-level evidence,
    # which the row-filtered writer is not allowed to inspect.
    assert _wait_until(current_deps, timeout=60) is not None
    _as(api, "writer", "writer")
    deps = current_deps()
    assert deps is not None and deps["current"] is True, deps
    assert any(
        item["key"] == "org:gold"
        for version in deps["versions"]
        for item in version["inputs"]
    ), deps
    path = "/tables/people/documents/person%3A1/artifacts/brief/dependencies"
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    _create_user(api, "outputreader", [("people", "read")])
    _create_user(api, "scopedreader", [("people", "read"), ("orgs", "read")])
    _as(api, "scopedreader", "scopedreader")
    assert api.get(path)["versions"], deps
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(
        "/auth/v1/users/scopedreader/row-filters/orgs", {"term": {"tier": "silver"}}
    )

    # Both dependency modes require access to the sources. Changing the
    # reader's row policy also restricts retained versions created earlier.
    for username, expected in (("outputreader", 403), ("scopedreader", 404)):
        _as(api, username, username)
        for query in ("", "?freshness=require_current&wait_timeout_ms=0"):
            rejected = api.request_raw("GET", path + query)
            assert rejected.status_code == expected, rejected.text
            assert "org:gold" not in rejected.text
            assert "versions" not in rejected.text
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(
        "/tables/people/artifacts/missing_card/enrichment",
        _enrichment(
            generator,
            {
                "org": {
                    "document": {"table": "orgs", "key_from": "/org_key"},
                    "fields": ["title"],
                    "required": False,
                },
            },
        ),
    )
    check_backfill("missing_card")
    api.batch_write(
        "people",
        {
            "inserts": {
                "person:absent": {
                    "org": "acme",
                    "org_key": "org:absent",
                    "body": "missing reference",
                }
            },
            "sync_level": "enrichments",
        },
    )
    missing_path = (
        "/tables/people/documents/person%3Aabsent/artifacts/missing_card/dependencies"
    )
    visible_absence = _wait_until(
        lambda: api.get(missing_path)["versions"] or None,
        timeout=60,
    )
    assert visible_absence is not None
    assert any(
        item["key"] == "org:absent"
        for version in visible_absence
        for item in version["absent"]
    ), visible_absence
    _as(api, "scopedreader", "scopedreader")
    hidden_absence = api.request_raw("GET", missing_path)
    assert hidden_absence.status_code == 404, hidden_absence.text
    assert "org:absent" not in hidden_absence.text

    _as(api, "writer", "writer")
    impact = api.post(
        "/tables/orgs/dependencies/impact", {"key": "org:gold", "limit": 20}
    )
    assert any(
        row["table"] == "people" and row["key"] == "person:1"
        for row in impact["dependents"]
    ), impact
    # The writer cannot see the silver org, so its lineage is not found.
    hidden_input = api.request_raw(
        "POST",
        "/tables/orgs/dependencies/impact",
        json={"key": "org:silver", "limit": 20},
    )
    assert hidden_input.status_code == 404, hidden_input.text

    # A caller whose row policies hide every person gets no dependent rows,
    # and the answer says it is incomplete.
    _as(api, "auditor", "auditor")
    filtered = api.post(
        "/tables/orgs/dependencies/impact", {"key": "org:gold", "limit": 20}
    )
    assert filtered["dependents"] == [], filtered
    assert filtered["complete"] is False, filtered
    hidden_dependent = api.request_raw(
        "GET", "/tables/people/documents/person%3A1/artifacts/brief/dependencies"
    )
    assert hidden_dependent.status_code == 404, hidden_dependent.text

    # Without credentials nothing is readable.
    api.s.headers.pop("Authorization", None)
    anonymous = api.request_raw(
        "GET", "/tables/people/documents/person%3A1/artifacts/brief/dependencies"
    )
    assert anonymous.status_code == 401, anonymous.text


def _manual_match(*, mode, target_table):
    # The manual edge itself needs no grant on the producer's input table.
    # Exercise both the return projection and an evaluation-only dependency.
    fields = ["body", "_artifacts.brief"] if mode == "return" else ["body"]
    query = {
        "fields": ["body"],
        "graph_queries": {
            "matches": {
                "index": "manual",
                "match": {
                    "anchor": "a",
                    "nodes": {
                        "a": {},
                        "b": {"table": target_table} if target_table else {},
                    },
                    "edges": [
                        {
                            "from": "a",
                            "to": "b",
                            "types": ["records" if target_table else "cites"],
                            "direction": "out",
                        }
                    ],
                },
                "return": {
                    "bindings": ["a", "b"],
                    "limit": 10,
                    "include_documents": True,
                    "fields": fields,
                },
            }
        },
        "limit": 10,
    }
    if mode != "return":
        value = {"field": "b.document._artifacts.brief.value"}
        query["evaluate"] = {
            "graph_query": "matches",
            "scope": "matches",
            "max_rows": 10,
            "compute": {"publication": value},
        }
        if mode == "where":
            query["evaluate"]["compute"] = {"found": {"literal": True}}
            query["evaluate"]["where"] = {"not": {"is_null": value}}
    return query


def _check_manual_match(api, path, *, allowed, marker, target_table=None):
    # Both predicates must survive coordination. For a qualified endpoint the
    # target's own row, not a same-key document on the source, decides admission.
    query = _manual_match(mode="return", target_table=target_table)
    nodes = query["graph_queries"]["matches"]["match"]["nodes"]
    nodes["a"]["filter"] = {"ids": ["origin"]}
    target = "public destination" if target_table else "public target"
    nodes["b"]["filter"] = {"term": target, "path": "/body"}
    filtered = api.request_raw("POST", path, json=query)
    if allowed:
        assert filtered.status_code == 200, filtered.text
        (row,) = filtered.json()["responses"][0]["graph_results"]["matches"]["rows"]
        assert row["a"]["key"] == "origin"
        assert row["b"]["document"]["body"] == target
        assert marker in str(row["b"]["document"]["_artifacts"]["brief"])
        nodes["b"]["filter"]["term"] = "wrong table"
        excluded = api.request_raw("POST", path, json=query)
        assert excluded.status_code == 200, excluded.text
        assert not excluded.json()["responses"][0]["graph_results"]["matches"].get(
            "rows"
        )
        assert "_artifacts" not in excluded.text
        # Reading a projection does not authorize testing arbitrary producer
        # values through the existence of a match.
        nodes["b"]["filter"] = {"term": "private", "path": "/_artifacts/brief/value"}
        rejected = api.request_raw("POST", path, json=query)
        assert rejected.status_code == 422, rejected.text
        assert "rows" not in rejected.json()
    else:
        assert filtered.status_code == 403, filtered.text
        assert marker not in filtered.text

    for mode in ("return", "compute", "where"):
        response = api.request_raw(
            "POST",
            path,
            json=_manual_match(mode=mode, target_table=target_table),
        )
        if not allowed:
            assert response.status_code == 403, response.text
            assert marker not in response.text
            continue
        assert response.status_code == 200, response.text
        result = response.json()["responses"][0]["graph_results"]["matches"]
        (row,) = result["rows"]
        assert row["a"]["key"] == "origin"
        target = row["b"]["document"]
        assert "source" not in target, target
        if mode == "return":
            assert marker in str(target.get("_artifacts", {}).get("brief")), target
        else:
            assert (
                "_artifacts" not in target and "_artifacts" not in row["a"]["document"]
            )
            if mode == "compute":
                assert marker in str(result["computed"][0]["publication"]), result
            else:
                assert result["computed"] == [{"found": True}], result


def _ranked_graph_source(api, generator):
    """Generate one ranked note from a walk whose middle hop can be revoked."""
    create_index_with_retry(
        api,
        "inputs",
        "links",
        {"type": "graph", "edge_types": [{"name": "cites"}]},
    )
    rows = {"end": {"org": "permitted", "title": "protected moon reference"}}
    for start, target in (("start", "middle"), ("middle", "end")):
        rows[start] = {
            "org": "restricted" if start == "middle" else "permitted",
            "_edges": {"links": {"cites": [{"target": target}]}},
        }
    api.batch_write("inputs", {"inserts": rows, "sync_level": "full_index"})
    walk = {
        "table": "inputs",
        "graph_queries": {
            "walk": {
                "index": "links",
                "traverse": {
                    "start": {"keys": [{"$source": "/start"}]},
                    "edge_types": ["cites"],
                    "max_depth": 2,
                },
            }
        },
    }
    ranking = {
        "table": "notes",
        "full_text_index": "lookup",
        "full_text_search": {"field": "statement", "match": "moon"},
        "limit": 1,
    }

    api.put(
        "/tables/notes/artifacts/note/enrichment",
        _enrichment(generator, {"reference": {"query": walk, "fields": ["title"]}}),
    )
    create_index_with_retry(
        api,
        "notes",
        "lookup",
        {
            "type": "full_text",
            "sources": [{"artifact": "note", "field": "statement"}],
        },
    )
    api.batch_write(
        "notes",
        {
            "inserts": {"note": {"body": "context", "start": "start"}},
            "sync_level": "full_index",
        },
    )

    def ready():
        result = api.request_raw(
            "POST",
            "/tables/notes/query",
            json={k: v for k, v in ranking.items() if k != "table"},
        )
        if result.status_code == 503:
            return False
        assert result.status_code == 200, result.text
        return "protected moon reference" in result.text

    assert _wait_until(ready, timeout=30)
    return {"query": ranking, "fields": ["statement"]}


def _check_ranked_graph_path(api, *, middle):
    """Distinguish loss of the intermediate hop from loss of the ranking table."""
    for key in ("start", "end"):
        assert api.get(f"/tables/inputs/documents/{key}")["org"] == "permitted"
    point = api.request_raw("GET", "/tables/inputs/documents/middle")
    if middle:
        assert point.status_code == 200 and point.json()["org"] == "restricted"
    else:
        assert point.status_code == 404, point.text
    query = {
        "graph_queries": {
            "path": {
                "index": "links",
                "traverse": {
                    "start": {"keys": ["start"]},
                    "edge_types": ["cites"],
                    "max_depth": 2,
                },
            }
        },
        "limit": 10,
    }
    result = api.post("/tables/inputs/query", query)["responses"][0]
    nodes = result["graph_results"]["path"]["nodes"]
    assert {node["key"] for node in nodes} == ({"middle", "end"} if middle else set())


def _check_ranked_note(api, revoked):
    """Read the generated ranking input directly under the same credential."""
    base = "/tables/notes/documents/note"
    row = api.request_raw("GET", base + "?fields=body,_artifacts.note")
    report = api.request_raw("GET", base + "/artifacts/note/dependencies")
    ranked = api.request_raw(
        "POST",
        "/tables/notes/query",
        json={
            "full_text_index": "lookup",
            "full_text_search": {"field": "statement", "match": "moon"},
            "highlight": {"fields": ["statement"]},
            "limit": 1,
        },
    )
    assert "row_digest" not in report.text and "evidence_ref" not in report.text
    # Losing the briefs' other input cannot remove access to the note.
    if revoked is None or revoked == "edge_inputs":
        for response in (row, report, ranked):
            assert response.status_code == 200
        note = row.json()
        assert note["body"] == "context"
        assert "protected moon reference" in (_statement_from_row(note, "note") or "")
        inputs = report.json()["versions"][-1]["inputs"]
        assert {source["key"] for source in inputs} == {"middle", "end"}
        _assert_artifact_highlight(ranked.json(), "note", "note", "moon")
        return

    if revoked == "notes":
        assert row.status_code == 403
        assert '"body"' not in row.text and '"_artifacts"' not in row.text
    else:
        # The graph source or only its middle hop is hidden. The ranking
        # table remains readable but its generated statement must disappear.
        assert row.status_code == 200
        assert row.json() == {"body": "context"}
    assert report.status_code == (404 if revoked == "middle" else 403)
    assert "versions" not in report.text
    assert "moon" not in row.text and "moon" not in report.text
    _assert_query_withheld(ranked, ("moon", "af1:asset:"))


def _check_ranked_graph_impact(api, output, keys, *, revoked=None):
    """Check the note and each reverse edge from the graph to both briefs."""
    _check_ranked_note(api, revoked)
    # The ranked snapshot records the hit by its artifact ID.
    ranked = "af1:asset:" + _artifact_identity("note", "note")
    note = [("notes", "note", "note")]
    briefs = sorted((output, key, "brief") for key in keys)
    for source, key, expected in (
        ("inputs", "middle", note),
        ("inputs", "end", note),
        ("notes", ranked, briefs),
    ):
        response = api.request_raw(
            "POST", f"/tables/{source}/dependencies/impact", json={"key": key}
        )
        assert "evidence_ref" not in response.text and "row_digest" not in response.text
        if source == revoked or key == revoked:
            assert response.status_code == (403 if source == revoked else 404)
            assert "dependents" not in response.text and "moon" not in response.text
            continue
        assert response.status_code == 200, response.text
        impact = response.json()
        assert impact["input"]["key"] == key
        # Even the visible end row must not reveal a note produced via the
        # hidden middle hop. Only the final briefs depend on edge_inputs.
        complete = revoked is None or (source == "inputs" and revoked == "edge_inputs")
        assert impact["complete"] is complete, impact
        assert sorted(
            (row["table"], row["key"], row["artifact"]) for row in impact["dependents"]
        ) == (expected if complete else []), impact


@pytest.mark.e2e_resource("antfly_process")
@_projection_cases(ranked_graph=True)
def test_generated_graph_and_ranked_index_recheck_source_grants(
    request,
    derived_artifact_auth_api,
    echo_generator,  # noqa: F811 - imported pytest fixture
    inference_reranker_server,
    openai_embedder,
    inference_embedder,
    num_shards,
    populated,
    ranked_graph,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("edge_inputs", {"num_shards": num_shards})
    output = _ProjectionTable(api, "edge_outputs", num_shards, populated)
    api.batch_write(
        "edge_inputs",
        {
            "inserts": {
                "source": {"title": "classified comet", "org": "allowed"},
                "target": {"title": "public", "org": "allowed"},
            }
        },
    )
    sources = {
        "source": {
            "document": {"table": "edge_inputs", "key_from": "/source"},
            "fields": ["title"],
        }
    }
    grants = [("edge_inputs", "read"), ("edge_outputs", "read")]
    if ranked_graph:
        for table in ("inputs", "notes"):
            api.create_table(table, {"num_shards": num_shards})
            grants.append((table, "read"))
        sources["reference"] = _ranked_graph_source(api, echo_generator)
    api.put(
        "/tables/edge_outputs/artifacts/brief/enrichment",
        _enrichment(echo_generator, sources),
    )
    output.create_index(
        "relations",
        {
            "type": "graph",
            "edge_types": [{"name": "cites"}],
            "source": {
                "artifact": "brief",
                "path": "$",
                "nodes": {"source": "{{ _doc.key }}", "target": "{{ _item.kind }}"},
                "edge": {"type": "cites", "edge_id": "{{ _doc.key }}"},
            },
        },
    )
    output.create_index(
        "brief_search",
        {"type": "full_text", "sources": [{"artifact": "brief", "field": "statement"}]},
    )
    output.create_index(
        "manual",
        {"type": "graph", "edge_types": [{"name": "cites"}]},
    )
    # Both vector producers read public text. Their ranked IDs may seed
    # the generated edge only while the reader can also read edge_inputs.
    for index, producer in (
        (
            "dense_seed",
            {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": openai_embedder,
            },
        ),
        (
            "sparse_seed",
            {
                "provider": "antfly",
                "model": "antfly-sparse-v1",
                "api_url": inference_embedder,
            },
        ),
    ):
        sparse = index == "sparse_seed"
        api.put(
            f"/tables/edge_outputs/artifacts/{index}/enrichment",
            {
                "kind": "embedding",
                "field": "seed_text",
                "producer": producer,
                **({} if sparse else {"expected_dims": 3}),
            },
        )
        output.create_index(
            index,
            {"type": "embeddings", "sparse": sparse, "sources": [{"artifact": index}]},
        )
    reader = "generated_reader"
    _create_user(api, reader, grants)
    keys = f"/auth/v1/users/{reader}/api-keys"
    inherited = api.post(keys, {"name": "inherit-source"})
    output_only = api.post(
        keys,
        {
            "name": "output-only",
            "permissions": [
                {"resource": "edge_outputs", "resource_type": "table", "type": "read"}
            ],
        },
    )
    filtered_source = api.post(
        keys,
        {
            "name": "filtered-source",
            "row_filter": {"edge_inputs": {"term": {"org": "allowed"}}},
        },
    )
    api.batch_write(
        "edge_outputs",
        {
            "inserts": {
                "origin": {
                    "body": "public document",
                    "seed_text": "vector start",
                    "source": "source",
                    "_edges": {"manual": {"cites": [{"target": "fact"}]}},
                },
                "fact": {"body": "public target", "source": "target"},
            },
            "sync_level": "enrichments",
        },
    )
    query_path = "/tables/edge_outputs/query"
    path = "/tables/edge_outputs/documents/origin?fields=body,_artifacts"
    graph = {
        "graph_queries": {
            "walk": {
                "index": "relations",
                "traverse": {
                    "start": {"keys": ["origin"]},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }

    def manual_projection(fields):
        return {
            "fields": ["body"],
            "graph_queries": {
                "walk": {
                    "index": "manual",
                    "traverse": {
                        "start": {"keys": ["origin"]},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                        "include_documents": True,
                        "fields": fields,
                    },
                }
            },
        }

    manual_public = manual_projection(["body"])
    manual_generated = manual_projection(["body", "_artifacts.brief"])
    manual_all = manual_projection(["body", "_artifacts"])
    # Resolve the dependent operation before its producer in declaration
    # order. The producer's audience and the consumer's physical index
    # must both survive dependency sorting, in either direction.
    chains = [
        {
            "graph_queries": {
                "back": {
                    "index": index,
                    "traverse": {
                        "start": {"result_ref": "$graph_results.walk"},
                        "edge_types": ["cites"],
                        "direction": "in",
                        "max_depth": 1,
                    },
                },
                **first["graph_queries"],
            },
            "limit": 10,
        }
        for first, index in ((graph, "manual"), (manual_public, "relations"))
    ]
    reverse = {
        "graph_queries": {
            direction: {
                "index": "relations",
                "traverse": {
                    "start": {"keys": ["fact"]},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                    "direction": direction,
                },
            }
            for direction in ("in", "both")
        },
        "limit": 10,
    }
    paths = {
        "graph_queries": {
            "incoming": {
                "index": "relations",
                "shortest_path": {
                    "from": {"key": "fact"},
                    "to": {"key": "origin"},
                    "direction": "in",
                    "edge_types": ["cites"],
                    "max_depth": 3,
                },
            },
            "outgoing": {
                "index": "relations",
                "k_shortest_paths": {
                    "from": {"key": "origin"},
                    "to": {"key": "fact"},
                    "k": 2,
                    "edge_types": ["cites"],
                    "max_depth": 3,
                },
            },
        },
        "limit": 10,
    }
    patterns = {
        "graph_queries": {
            direction: {
                "index": "relations",
                "match": {
                    "anchor": "a",
                    "nodes": {"a": {}, "b": {}},
                    "edges": [
                        {
                            "from": "a",
                            "to": "b",
                            "types": ["cites"],
                            "direction": direction,
                        }
                    ],
                },
                "return": {
                    "bindings": ["a", "b"],
                    "limit": 10,
                    "include_documents": True,
                    "fields": ["body"],
                },
            }
            for direction in ("in", "out")
        },
        "limit": 10,
    }
    # Both manual traversals inherit the generated MATCH audience.
    # Selecting b (the target) yields "fact" in both matching rows.
    bound_chain = {
        "graph_queries": {
            "forward": {
                "index": "manual",
                "traverse": {
                    "start": {"result_ref": "$graph_results.back"},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            },
            "back": {
                "index": "manual",
                "traverse": {
                    "start": {"result_ref": "$graph_results.seed", "binding": "b"},
                    "direction": "in",
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            },
            "seed": patterns["graph_queries"]["out"],
        },
        "limit": 10,
    }
    search = {
        "full_text_index": "brief_search",
        "full_text_search": {"field": "statement", "match": "comet"},
        "highlight": {"fields": ["statement"]},
        "limit": 10,
    }
    ranked_walk = {**search, **graph}
    # Leave the primary text index implicit. Its ranked page supplies
    # the starting identities for a separately protected edge expansion.
    primary_walk = {
        "full_text_search": {"field": "body", "match": "document"},
        "graph_queries": {
            "walk": {
                "index": "relations",
                "traverse": {
                    "start": {"result_ref": "$query_results", "limit": 1},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }
    vector_walks = [
        {
            "embeddings": {index: vector},
            "indexes": [index],
            "filter_query": {"query": "body:public"},
            "graph_queries": primary_walk["graph_queries"],
            "limit": 10,
        }
        for index, vector in (
            ("dense_seed", [1.0, 0.0, 0.0]),
            ("sparse_seed", {"indices": [7, 42], "values": [1.0, 0.5]}),
        )
    ]
    filtered_walk = {
        **primary_walk,
        "filter_query": {"query": "body:public"},
    }
    # The anchor stays ranked, but the exclusion also applies during
    # graph node admission and must drop the matching destination.
    excluded_walk = {**filtered_walk, "exclusion_query": {"query": "body:target"}}
    # The ranked index is the only consumer of generated data. Its grant
    # must cover the combined response, including the manual edge read.
    ranked_manual = {**search, **manual_public}
    count = {**search, "count": True, "limit": 0}

    def assert_manual_projection(result):
        # The generated hit has kind and statement, but no body. Highlighting
        # the statement must leave the body-only projection empty.
        (hit,) = result["hits"]["hits"]
        assert hit["_source"] == {}
        assert set(hit["_highlights"]) == {"statement"}
        outside = {key: value for key, value in hit.items() if key != "_highlights"}
        assert "classified" not in json.dumps(outside).lower()
        graphs = result["graph_results"]
        assert set(graphs) == {"walk"}
        (target,) = graphs["walk"]["nodes"]
        assert target["document"] == {"body": "public target"}
        graph_json = json.dumps(graphs).lower()
        for marker in ("classified", '"statement"', '"_artifacts"'):
            assert marker not in graph_json

    reachable = {
        "query": {
            "bool": {
                "filter": [
                    {
                        "reachable": {
                            "index": "relations",
                            "start": {"keys": ["origin"]},
                            "edge_types": ["cites"],
                            "max_depth": 1,
                        }
                    }
                ]
            }
        },
        "limit": 10,
    }
    fused = {
        "retrievers": {
            "text": {
                "text": {"query": {"match": {"field": "body", "text": "document"}}}
            },
            "near": {
                "traverse": {
                    "index": "relations",
                    "start": {"result_ref": "$retrievers.text", "limit": 1},
                    "edge_types": ["cites"],
                    "max_depth": 1,
                }
            },
        },
        "fusion": {"method": "rrf", "weights": {"text": 1, "near": 1}},
        "limit": 10,
    }

    def with_node_filter(query, path, prefix):
        filtered = copy.deepcopy(query)
        if "retrievers" in filtered:
            traversal = filtered["retrievers"]["near"]["traverse"]
        else:
            traversal = filtered["graph_queries"]["walk"]["traverse"]
        traversal["filter"] = {"path": path, "prefix": prefix}
        return filtered

    # The traversal checks its starting node and destination.
    stored_walk = with_node_filter(graph, "/body", "public")

    edge_observations = {}

    def edge_published(initial):
        response = api.request_raw("POST", query_path, json=reachable)
        code = response.status_code
        edge_observations[code] = edge_observations.get(code, 0) + 1
        if initial and _setup_unavailable(response) == "index_rebuilding":
            return None
        assert response.status_code == 200, response.text
        return response.json()["responses"][0]["hits"]["hits"]

    def visible(*, initial=False):
        _as(api, reader, reader)
        assert "classified comet" in str(api.get(path)["_artifacts"]["brief"])
        # Graph contributors publish asynchronously after the generator responds.
        edge_observations.clear()
        hits = _wait_until(lambda: edge_published(initial), timeout=30)
        assert hits, (
            edge_observations,
            _projection_status(api, "edge_outputs", "relations"),
        )
        assert {hit["_id"] for hit in hits} == {"fact"}
        # A reachable hit proves the edge was published. A traversal can
        # still need a backfilling reader on another range. Only the first
        # populated traversal may wait for that exact readiness response.
        traversal = _public_projection_control(
            lambda: api.request_raw("POST", query_path, json=graph, timeout=10),
            initial=initial,
        )
        walk = traversal.json()["responses"][0]["graph_results"]["walk"]
        assert {node["key"] for node in walk["nodes"]} == {"fact"}, walk
        filtered = api.post(query_path, stored_walk)["responses"][0]["graph_results"]
        assert [node["key"] for node in filtered["walk"]["nodes"]] == ["fact"]
        for query in (graph, fused):
            reserved = with_node_filter(query, "/_artifacts/brief/value", "public")
            rejected = api.request_raw("POST", query_path, json=reserved)
            assert rejected.status_code == 422, rejected.text
            assert '"fact"' not in rejected.text
        for projection in (manual_public, manual_generated, manual_all):
            if initial and projection is manual_public:
                # The generated relations graph can be ready before the
                # separate manual edge index has finished backfilling.
                result = _public_projection_control(
                    lambda: api.request_raw("POST", query_path, json=manual_public),
                    initial=True,
                ).json()
            else:
                result = api.post(query_path, projection)
            manual = result["responses"][0]["graph_results"]["walk"]
            assert {node["key"] for node in manual["nodes"]} == {"fact"}, manual
            document = manual["nodes"][0]["document"]
            if projection is manual_public:
                assert document == {"body": "public target"}
            else:
                assert "brief" in document.get("_artifacts", {}), document
                assert "source" not in document
        _check_manual_match(api, query_path, allowed=True, marker="public")
        for chain in chains:
            results = api.post(query_path, chain)["responses"][0]["graph_results"]
            assert {node["key"] for node in results["walk"]["nodes"]} == {"fact"}
            assert "origin" in {node["key"] for node in results["back"]["nodes"]}
        results = api.post(query_path, reverse)["responses"][0]["graph_results"]
        for direction in ("in", "both"):
            assert "origin" in {node["key"] for node in results[direction]["nodes"]}, (
                results
            )
        results = api.post(query_path, paths)["responses"][0]["graph_results"]
        for name, expected in (
            ("incoming", ["fact", "origin"]),
            ("outgoing", ["origin", "fact"]),
        ):
            (found,) = results[name]["paths"]
            assert [node["key"] for node in found["path"]["nodes"]] == expected
        results = api.post(query_path, patterns)["responses"][0]["graph_results"]
        for name, expected in (("in", ("fact", "origin")), ("out", ("origin", "fact"))):
            # Both generated artifacts target "fact", including its own edge.
            rows = results[name]["rows"]
            assert sorted((row["a"]["key"], row["b"]["key"]) for row in rows) == sorted(
                [expected, ("fact", "fact")]
            ), rows
            for row in rows:
                for binding in row.values():
                    assert binding["document"] == {
                        "body": "public document"
                        if binding["key"] == "origin"
                        else "public target"
                    }
        results = api.post(query_path, bound_chain)["responses"][0]["graph_results"]
        assert [node["key"] for node in results["forward"]["nodes"]] == ["fact"]
        assert {node["key"] for node in results["back"]["nodes"]} == {"origin"}
        for query, expected_nodes in (
            (primary_walk, ["fact"]),
            *((query, ["fact"]) for query in vector_walks),
            (filtered_walk, ["fact"]),
            (excluded_walk, []),
        ):
            seeded = api.post(query_path, query)["responses"][0]
            assert [hit["_id"] for hit in seeded["hits"]["hits"]] == ["origin"]
            assert [
                node["key"] for node in seeded["graph_results"]["walk"]["nodes"]
            ] == expected_nodes, query
        for query in (ranked_walk, ranked_manual):
            combined = api.post(query_path, query)
            _assert_artifact_highlight(combined, "origin", "brief", "classified")
            if query is ranked_manual:
                assert_manual_projection(combined["responses"][0])
            walk = combined["responses"][0]["graph_results"]["walk"]
            assert {node["key"] for node in walk["nodes"]} == {"fact"}, walk
        result = api.post(query_path, fused)["responses"][0]
        assert {hit["_id"] for hit in result["hits"]["hits"]} == {"origin", "fact"}, (
            result
        )
        result = api.post(query_path, search)
        _assert_artifact_highlight(result, "origin", "brief", "classified")
        assert (
            api.post(query_path, count)["responses"][0]["hits"]["total"]["value"] == 1
        )

    def denied(key=None, *, cold=False):
        if key is None:
            _as(api, reader, reader)
        else:
            api.s.headers["Authorization"] = f"Bearer {key['encoded']}"

        response = _public_projection_control(
            lambda: api.request_raw("POST", query_path, json=manual_public, timeout=10),
            cold=cold,
        )
        public = response.json()["responses"][0]["graph_results"]["walk"]
        assert {node["key"] for node in public["nodes"]} == {"fact"}, public
        _check_manual_match(api, query_path, allowed=False, marker="classified comet")
        for query in (
            manual_generated,
            manual_all,
            graph,
            stored_walk,
            *chains,
            reverse,
            paths,
            patterns,
            bound_chain,
            search,
            ranked_walk,
            primary_walk,
            *vector_walks,
            filtered_walk,
            excluded_walk,
            ranked_manual,
            count,
            reachable,
            fused,
        ):
            response = api.request_raw("POST", query_path, json=query)
            _assert_query_withheld(response, ("classified", '"fact"'))
        assert api.get(path)["body"] == "public document"

    # The two generated documents can publish on different shards.
    # Wait only during setup, before exercising immediate grant changes.
    def await_statement(key, expected):
        observed = {}

        def published():
            response = api.request_raw(
                "GET",
                f"/tables/edge_outputs/documents/{key}?fields=_artifacts.brief",
                timeout=10,
            )
            observed["http_status"] = response.status_code
            if response.status_code == 404:
                return False
            if response.status_code == 503:
                reason = _setup_unavailable(response)
                if reason:
                    observed[reason] = observed.get(reason, 0) + 1
                    return False
            response.raise_for_status()
            statement = _statement_from_row(response.json(), "brief")
            observed["statement_present"] = statement is not None
            return expected in (statement or "")

        if not _wait_until(published):
            observed["generator_inputs"] = len(echo_generator.inputs)
            observed["generator_errors"] = len(echo_generator.errors)
            progress = _projection_status(api, "edge_outputs", "brief_search")
            pytest.fail(f"graph setup {key} did not converge: {observed}, {progress}")

    await_statement("origin", "classified comet")
    await_statement("fact", "public")
    if ranked_graph:
        swap(api.s, api.url, "edge_outputs", "brief_search", "ranked-graph")
        inherited_tables = {
            "srv:" + str(api.get(f"/tables/{table}")["table_id"])
            for table in ("inputs", "notes")
        }
    visible(initial=populated)

    # The same owner can alternate keys on a warm connection. A key
    # restricted to the output or one source row cannot read the corpus.
    def inherited_visible():
        api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
        result = api.post(query_path, ranked_walk)
        _assert_artifact_highlight(result, "origin", "brief", "classified")
        walk = result["responses"][0]["graph_results"]["walk"]
        assert [node["key"] for node in walk["nodes"]] == ["fact"]

    def check_ranked_chain(status, *, revoked=None):
        api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
        anchor = api.get(path)
        assert anchor["body"] == "public document"
        assert api.get("/tables/edge_outputs/documents/fact?fields=body") == {
            "body": "public target"
        }
        report = api.request_raw(
            "GET", "/tables/edge_outputs/documents/origin/artifacts/brief/dependencies"
        )
        assert report.status_code == status, report.text
        if status == 200:
            assert "protected moon reference" in str(anchor["_artifacts"]["brief"])
            assert inherited_tables <= set(
                report.json()["versions"][-1]["inherited_source_table_ids"]
            )
        else:
            assert "brief" not in anchor.get("_artifacts", {})
            assert "versions" not in report.text and "moon" not in report.text
        _check_ranked_graph_impact(
            api, "edge_outputs", ("origin", "fact"), revoked=revoked
        )
        # The public manual edge still works. A generated edge, even when
        # read independently of the ranked page, requires both upstream grants.
        public = api.post(query_path, manual_public)["responses"][0]
        assert [n["key"] for n in public["graph_results"]["walk"]["nodes"]] == ["fact"]
        # Both briefs use the same ranked note. Only the title reached
        # through the middle hop contributes "moon" to their statements.
        title_search = {
            **search,
            "full_text_index": "live",
            "full_text_search": {"field": "statement", "match": "moon"},
        }
        for query in (
            graph,
            {**search, "full_text_index": "live"},
            {**ranked_walk, "full_text_index": "live"},
            title_search,
        ):
            result = api.request_raw("POST", query_path, json=query)
            if status != 200:
                assert result.status_code == 403, result.text
                for marker in (
                    "moon",
                    "classified",
                    '"_highlights"',
                    '"hits"',
                    '"graph_results"',
                ):
                    assert marker not in result.text
                continue
            assert result.status_code == 200, result.text
            if query is title_search:
                hits = result.json()["responses"][0]["hits"]["hits"]
                assert sorted(hit["_id"] for hit in hits) == sorted(
                    "af1:asset:" + _artifact_identity(key, "brief")
                    for key in ("origin", "fact")
                )
                for hit in hits:
                    assert any(
                        "moon" in fragment["text"].lower()
                        for fragment in hit["_highlights"]["statement"]
                    )
            elif "full_text_index" in query:
                _assert_artifact_highlight(
                    result.json(), "origin", "brief", "classified"
                )
            if "graph_queries" in query:
                walk = result.json()["responses"][0]["graph_results"]["walk"]
                assert [node["key"] for node in walk["nodes"]] == ["fact"]

    if ranked_graph:
        # Keep one warmed key and all destination grants. Revoke each
        # upstream dependency in isolation and restore it before the next.
        check_ranked_chain(200)
        policy = f"/auth/v1/users/{reader}/row-filters/inputs"
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        api.put(policy, {"term": {"org": "permitted"}})
        check_ranked_chain(404, revoked="middle")
        _check_ranked_graph_path(api, middle=False)
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        api.delete(policy)
        check_ranked_chain(200)
        permissions = f"/auth/v1/users/{reader}/permissions"
        for table in ("notes", "inputs"):
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
            api.delete(f"{permissions}?resource={table}&resourceType=table")
            check_ranked_chain(403, revoked=table)
            if table == "notes":
                _check_ranked_graph_path(api, middle=True)
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
            api.post(
                permissions,
                {"resource": table, "resource_type": "table", "type": "read"},
            )
            check_ranked_chain(200)

    inherited_visible()
    denied(output_only)
    denied(filtered_source)
    inherited_visible()
    _as(api, reader, reader)
    # Supply query text for the reranker but no lexical hits in the
    # vector cases. Only the generated edge depends on edge_inputs.
    # Reverse the dependency for the last case. The generated text
    # supplies a highlighted snippet and the graph reads public edges.
    # A grant change during reranking must invalidate both result sets.
    private = (
        "classified",
        '"fact"',
        '"origin"',
        _artifact_identity("origin", "brief"),
    )
    for step, seeded_walk in (
        ("text-walk", primary_walk),
        *((walk["indexes"][0], walk) for walk in vector_walks),
        ("snippet-walk", ranked_manual),
    ):
        fresh, blocked = _check_model_revision(
            api,
            inference_reranker_server,
            query_path,
            {
                "full_text_search": {"field": "body", "match": "unmatched"},
                **seeded_walk,
                "profile": True,
                "reranker": {
                    "provider": "antfly",
                    "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                    "url": inference_reranker_server.url,
                    "field": "statement" if seeded_walk is ranked_manual else "body",
                },
            },
            reader,
            f"/auth/v1/users/{reader}/row-filters/edge_inputs",
            private,
        )
        if seeded_walk is ranked_manual:
            _assert_artifact_highlight(
                {"responses": [fresh]}, "origin", "brief", "classified"
            )
            assert_manual_projection(fresh)
        else:
            assert [hit["_id"] for hit in fresh["hits"]["hits"]] == ["origin"]
        assert [n["key"] for n in fresh["graph_results"]["walk"]["nodes"]] == ["fact"]
        _record_revocation(request, step, blocked)
    # Invalidate a bearer credential while reranking the protected text.
    # The same response carries a generated MATCH and two dependent manual
    # traversals. None of their bindings may survive the revocation.
    fresh, blocked, retry = _check_rerank_key_revocation(
        api,
        inference_reranker_server,
        query_path,
        {
            **search,
            **bound_chain,
            "profile": True,
            "reranker": {
                "provider": "antfly",
                "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                "url": inference_reranker_server.url,
                "field": "statement",
            },
        },
        reader,
        (*private, '"rows"', '"nodes"'),
    )
    _assert_artifact_highlight({"responses": [fresh]}, "origin", "brief", "classified")
    results = fresh["graph_results"]
    assert {row["b"]["key"] for row in results["seed"]["rows"]} == {"fact"}
    assert [node["key"] for node in results["back"]["nodes"]] == ["origin"]
    assert [node["key"] for node in results["forward"]["nodes"]] == ["fact"]
    _record_revocation(request, "snippet-match-key", blocked, retry)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    permissions = f"/auth/v1/users/{reader}/permissions"
    removed = api.request_raw(
        "DELETE", permissions + "?resource=edge_inputs&resourceType=table"
    )
    assert removed.status_code == 204, removed.text
    denied()
    assert "brief" not in api.get(path).get("_artifacts", {})
    denied(inherited)
    _restart_artifact_cluster(api)
    # Both backends can register before the first distributed graph read.
    # Only the public control may wait for the cold readiness envelope.
    denied(cold=True)
    denied(inherited)
    if ranked_graph:
        check_ranked_chain(403, revoked="edge_inputs")
        _check_ranked_graph_path(api, middle=True)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.post(
        permissions,
        {"resource": "edge_inputs", "resource_type": "table", "type": "read"},
    )
    visible()
    inherited_visible()
    if ranked_graph:
        check_ranked_chain(200)
    denied(output_only)
    denied(filtered_source)

    # Matching the one recorded row cannot authorize a whole corpus or adjacency.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    policy = f"/auth/v1/users/{reader}/row-filters/edge_inputs"
    api.put(policy, {"term": {"org": "allowed"}})
    denied()
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    assert api.request_raw("DELETE", policy).status_code == 204
    visible()


@pytest.mark.e2e_resource("antfly_process")
@_replicated_artifact_backends
@pytest.mark.parametrize("num_shards", [1, NUM_SHARDS])
def test_graph_source_qualifiers_preserve_row_grants_and_membership(
    derived_artifact_auth_api, num_shards
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    table = "source_links"
    api.create_table(
        table,
        {
            "num_shards": num_shards,
            "schema": {
                "default_type": "doc",
                "document_schemas": {
                    "doc": {
                        "schema": {
                            "type": "object",
                            "additionalProperties": True,
                            "properties": {"org": {"type": "keyword"}},
                        }
                    }
                },
            },
            "indexes": {"tenants": {"type": "algebraic", "derive_from_schema": True}},
        },
    )
    table_id = api.get(f"/tables/{table}")["table_id"]
    physical = _physical_table(api, table_id)
    # Exercise a join across distinct ranges instead of letting all three
    # documents land on the last shard of the replicated fixture.
    origin, peer, other = "origin", "peer", "other"
    if num_shards == NUM_SHARDS:
        ranges = sorted(
            (
                row
                for row in _artifact_metadata(api)["ranges"]
                if int(row["table_id"]) == int(table_id)
            ),
            key=lambda row: row["start_key"],
        )
        assert len({row["group_id"] for row in ranges}) == 3
        origin, peer, other = [
            (row["start_key"] or "0000") + "-" + suffix
            for row, suffix in zip(ranges, (origin, peer, other), strict=True)
        ]
        for row, key in zip(ranges, (origin, peer, other), strict=True):
            assert row["start_key"] <= key
            assert row["end_key"] is None or key < row["end_key"]

    forms = {"logical": table, "physical": physical, "local": None}
    create_index_with_retry(
        api,
        table,
        "manual",
        {"type": "graph", "edge_types": [{"name": name} for name in forms]},
    )
    edges = {}
    for name, qualifier in forms.items():
        edges[name] = [
            {
                "target": key,
                **({"metadata": {"target_table": qualifier}} if qualifier else {}),
            }
            for key in (peer, other)
        ]
    api.batch_write(
        table,
        {
            "inserts": {
                origin: {
                    "body": "public anchor",
                    "org": "alpha",
                    "_edges": {"manual": edges},
                },
                peer: {"body": "public neighbor", "org": "alpha"},
                other: {
                    "body": "private comet",
                    "title": secrets.token_hex(24),
                    "org": "beta",
                },
            },
            # The first reader request immediately joins lexical hits, graph
            # edges and row predicates. Wait for all three projections here.
            "sync_level": "full_index",
        },
    )
    reader = "source_link_reader"
    _create_user(api, reader, [(table, "read")])
    observer = "source_link_observer"
    _create_user(api, observer, [(table, "read")])
    keys = f"/auth/v1/users/{reader}/api-keys"
    inherited = api.post(keys, {"name": "inherited"})
    limited = api.post(
        keys, {"name": "scoped", "row_filter": {table: {"term": {"org": "alpha"}}}}
    )
    no_anchor = api.post(
        keys, {"name": "no-anchor", "row_filter": {table: {"term": {"org": "beta"}}}}
    )
    query = {
        "full_text_search": {"field": "body", "match": "anchor"},
        "fields": ["body"],
        "graph_queries": {
            name: {
                "index": "manual",
                "traverse": {
                    "start": {"result_ref": "$query_results", "limit": 1},
                    "edge_types": [name],
                    "max_depth": 1,
                    "include_documents": True,
                    "fields": ["body"],
                },
            }
            for name in forms
        },
        "limit": 10,
    }

    # MATCH declares a logical table and reads edges with durable physical
    # qualifiers. Its independent anchors ignore retrieval filters but
    # both bindings must stay inside the source row grant.
    match = _manual_match(mode="return", target_table=table)["graph_queries"]["matches"]
    match["match"]["nodes"]["a"] = {"filter": {"ids": [origin]}}
    match["match"]["edges"][0]["types"] = ["physical"]
    match["return"]["fields"] = ["body"]
    query["graph_queries"]["matches"] = match

    def check(expected, authorized, **filters):
        page = api.post(f"/tables/{table}/query", {**query, **filters})["responses"][0]
        assert [hit["_id"] for hit in page["hits"]["hits"]] == [origin]
        for name in forms:
            nodes = page["graph_results"][name]["nodes"]
            assert {node["key"] for node in nodes} == expected, (name, nodes)
        rows = page["graph_results"]["matches"]["rows"]
        assert {(row["a"]["key"], row["b"]["key"]) for row in rows} == {
            (origin, key) for key in authorized
        }
        for row in rows:
            target = row["b"]
            expected_body = (
                "private comet" if target["key"] == other else "public neighbor"
            )
            assert target["document"]["body"] == expected_body
        if other not in authorized:
            assert "private comet" not in str(page)

    _as(api, reader, reader)
    both = {peer, other}
    check(both, both)
    check({peer}, both, filter_query={"query": "body:public"})
    check({peer}, both, exclusion_query={"query": "body:private"})
    api.s.headers["Authorization"] = f"Bearer {limited['encoded']}"
    check({peer}, {peer})
    check(set(), {peer}, exclusion_query={"query": "body:neighbor"})

    def denied_anchor(token):
        api.s.headers["Authorization"] = f"Bearer {token['encoded']}"
        page = api.post(f"/tables/{table}/query", query)["responses"][0]
        assert not page["hits"]["hits"]
        assert not page["graph_results"]["matches"]["rows"]
        for name in forms:
            assert not page["graph_results"][name]["nodes"]
        assert "public anchor" not in str(page)

    denied_anchor(no_anchor)
    # Alternate two principals on a warm gateway. Narrowing the owner must
    # drop only the beta neighbor from traversal and MATCH for its live key.
    policy = f"/auth/v1/users/{reader}/row-filters/{table}"
    api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
    check(both, both)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(policy, {"term": {"org": "alpha"}})
    api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
    check({peer}, {peer})
    _as(api, observer, observer)
    check(both, both)
    _as(api, reader, reader)
    check({peer}, {peer})

    # Replace the policy without a grant gap. The alpha-only key must
    # intersect the new beta-only owner grant and lose its anchor too.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(policy, {"term": {"org": "beta"}})
    denied_anchor(inherited)
    denied_anchor(limited)
    if isinstance(api, _ReplicatedArtifactApi):
        api.restart()
        denied_anchor(limited)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    assert api.request_raw("DELETE", policy).status_code == 204
    api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
    check(both, both)
    api.s.headers["Authorization"] = f"Bearer {limited['encoded']}"
    check({peer}, {peer})
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.delete(f"{keys}/{limited['key_id']}")
    api.s.headers["Authorization"] = f"Bearer {limited['encoded']}"
    revoked = api.request_raw("POST", f"/tables/{table}/query", json=query, timeout=15)
    assert revoked.status_code == 401, revoked.text
    assert "graph_results" not in revoked.text and "public anchor" not in revoked.text


@pytest.mark.e2e_resource("antfly_process")
@_replicated_artifact_backends
@pytest.mark.parametrize("num_shards", [1, NUM_SHARDS])
def test_graph_target_rechecks_its_own_artifact_sources(
    derived_artifact_auth_api,
    echo_generator,  # noqa: F811 - imported pytest fixture
    num_shards,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for table in ("links", "targets", "inputs", "bridge_inputs"):
        api.create_table(table, {"num_shards": num_shards})
    bridge_marker = "restricted pulsar"
    api.batch_write("bridge_inputs", {"inserts": {"secret": {"title": bridge_marker}}})
    api.put(
        "/tables/links/artifacts/bridge/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "bridge_inputs", "key_from": "/source"},
                    "fields": ["title"],
                },
            },
        ),
    )
    marker = "restricted nebula"
    api.batch_write(
        "inputs", {"inserts": {"secret": {"title": marker, "org": "allowed"}}}
    )
    api.put(
        "/tables/targets/artifacts/brief/enrichment",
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
    api.batch_write(
        "targets",
        {
            "inserts": {
                "destination": {
                    "body": "public destination",
                    "source": "secret",
                }
            },
            "sync_level": "enrichments",
        },
    )
    create_index_with_retry(
        api,
        "links",
        "manual",
        {
            "type": "graph",
            "edge_types": [
                {"name": "cites"},
                {"name": "records"},
                {"name": "blocks"},
                {"name": "notes"},
                {"name": "through"},
                {"name": "references"},
            ],
        },
    )
    # MATCH resolves the declared alias to its durable table identity.
    # Use the same physical endpoint a generated edge records.
    target_id = api.get("/tables/targets")["table_id"]
    physical = _physical_table(api, target_id)
    edge = {"target": "destination", "metadata": {"target_table": "targets"}}
    qualified = {"target": "destination", "metadata": {"target_table": physical}}
    api.batch_write(
        "links",
        {
            "inserts": {
                "origin": {
                    "body": "public origin",
                    "_edges": {
                        "manual": {
                            "cites": [edge],
                            "records": [qualified],
                            "notes": [{"target": "destination"}],
                            "through": [{"target": "middle"}],
                        }
                    },
                },
                "destination": {"body": "wrong table"},
                "middle": {
                    "body": "public middle",
                    "source": "secret",
                    "_edges": {
                        "manual": {
                            "through": [{"target": "leaf"}],
                            # Same key, different table. A reverse read by
                            # key alone would admit a second, incorrect row.
                            "references": [{"target": "destination"}],
                        }
                    },
                },
                "leaf": {
                    "body": "public leaf",
                    "_edges": {"manual": {"references": [qualified]}},
                },
            },
            "sync_level": "enrichments",
        },
    )
    reader = "target_reader"
    _create_user(
        api,
        reader,
        [(table, "read") for table in ("links", "targets", "inputs", "bridge_inputs")],
    )
    path = "/tables/targets/documents/destination?fields=body,_artifacts"
    assert _wait_until(lambda: marker in str(api.get(path).get("_artifacts", {})))

    def walk(fields):
        query = {
            "fields": ["body"],
            "graph_queries": {
                "walk": {
                    "index": "manual",
                    "traverse": {
                        "start": {"keys": ["origin"]},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                        "include_documents": True,
                        "fields": fields,
                    },
                }
            },
        }
        return api.request_raw("POST", "/tables/links/query", json=query)

    def optional_target(allowed):
        # Reverse the roles. The required match is local, and only the
        # optional branch requests the protected remote publication.
        query = _manual_match(mode="return", target_table=None)
        matches = query["graph_queries"]["matches"]
        matches["match"]["edges"][0]["types"] = ["notes"]
        matches["match"]["optional"] = [
            {
                "nodes": {"remote": {"table": "targets"}},
                "edges": [{"from": "a", "to": "remote", "types": ["records"]}],
            },
            {
                "nodes": {"absent": {"table": "targets"}},
                "edges": [{"from": "a", "to": "absent", "types": ["blocks"]}],
            },
        ]
        matches["return"]["bindings"].extend(["remote", "absent"])
        result = api.request_raw("POST", "/tables/links/query", json=query)
        if allowed:
            assert result.status_code == 200, result.text
            (row,) = result.json()["responses"][0]["graph_results"]["matches"]["rows"]
            assert row["b"]["key"] == row["remote"]["key"] == "destination"
            assert row["b"]["document"] == {"body": "wrong table", "_artifacts": {}}
            assert row["absent"] is None
            assert marker in str(row["remote"]["document"]["_artifacts"]["brief"])
        else:
            assert result.status_code == 403, result.text
            assert marker not in result.text
            assert '"graph_results"' not in result.text

    def junction(allowed, *, remote=False):
        # Only the middle binding consumes a generated artifact. The local
        # chain and the shared remote target have independent source grants.
        query = _manual_match(
            mode="compute", target_table="targets" if remote else None
        )
        matches = query["graph_queries"]["matches"]
        matches["match"]["nodes"]["a"]["filter"] = {"ids": ["origin"]}
        matches["match"]["nodes"]["c"] = {}
        if remote:
            # origin -> targets.destination <- leaf. Both adjacency reads
            # must use links.manual, even when starting from the target.
            matches["match"]["edges"].append(
                {"from": "c", "to": "b", "types": ["references"], "direction": "out"}
            )
            expected, protected = "public destination", marker
        else:
            matches["match"]["edges"] = [
                {"from": "a", "to": "b", "types": ["through"]},
                {"from": "b", "to": "c", "types": ["through"]},
            ]
            expected, protected = "public middle", bridge_marker
            query["evaluate"]["compute"]["publication"] = {
                "field": "b.document._artifacts.bridge.value"
            }
        matches["return"]["bindings"].append("c")
        evaluate = query.pop("evaluate")
        result = api.request_raw("POST", "/tables/links/query", json=query, timeout=30)
        assert result.status_code == 200, result.text
        (row,) = result.json()["responses"][0]["graph_results"]["matches"]["rows"]
        assert row["b"]["document"] == {"body": expected}
        assert row["c"]["key"] == "leaf"
        assert row["c"]["document"] == {"body": "public leaf"}
        assert marker not in result.text and bridge_marker not in result.text
        query["evaluate"] = evaluate
        result = api.request_raw("POST", "/tables/links/query", json=query, timeout=30)
        if allowed:
            assert result.status_code == 200, result.text
            graph = result.json()["responses"][0]["graph_results"]["matches"]
            (publication,) = graph["computed"]
            assert protected in str(publication["publication"])
        else:
            assert result.status_code == 403, result.text
            assert marker not in result.text and bridge_marker not in result.text
            assert '"graph_results"' not in result.text

    def check(allowed, *, cold=False):
        _as(api, reader, reader)
        public = _public_projection_control(lambda: walk(["body"]), cold=cold)
        assert "public destination" in public.text and marker not in public.text, (
            public.text
        )
        _check_manual_match(
            api,
            "/tables/links/query",
            allowed=allowed,
            marker=marker,
            target_table="targets",
        )
        # A correlated absence check reads the source's manual graph.
        # The resulting document still needs the target producer's grants.
        query = _manual_match(mode="return", target_table="targets")
        matches = query["graph_queries"]["matches"]
        probe = {"from": "a", "to": "b", "types": ["blocks"], "direction": "out"}
        matches["match"]["where"] = {
            "and": [
                {"not_equal": {"left": {"alias": "a"}, "right": {"alias": "b"}}},
                {"not_exists": {"edges": [probe]}},
            ]
        }
        result = api.request_raw("POST", "/tables/links/query", json=query)
        if allowed:
            assert result.status_code == 200, result.text
            (row,) = result.json()["responses"][0]["graph_results"]["matches"]["rows"]
            assert marker in str(row["b"]["document"]["_artifacts"]["brief"])
            probe["types"] = ["records"]
            excluded = api.request_raw("POST", "/tables/links/query", json=query)
            assert excluded.status_code == 200, excluded.text
            assert not excluded.json()["responses"][0]["graph_results"]["matches"].get(
                "rows"
            )
            assert marker not in excluded.text
        else:
            assert result.status_code == 403, result.text
            assert marker not in result.text
        # An optional local branch can bind the same key as the remote
        # terminal. Its public row cannot authorize the remote publication.
        query = _manual_match(mode="return", target_table="targets")
        matches = query["graph_queries"]["matches"]
        matches["match"]["optional"] = [
            {
                "nodes": {"local": {}},
                "edges": [{"from": "a", "to": "local", "types": ["notes"]}],
                "where": {
                    "not_equal": {"left": {"alias": "local"}, "right": {"alias": "b"}}
                },
            },
            {
                "nodes": {"missing": {}},
                "edges": [{"from": "local", "to": "missing", "types": ["blocks"]}],
            },
        ]
        matches["return"]["bindings"].extend(["local", "missing"])
        result = api.request_raw("POST", "/tables/links/query", json=query)
        if allowed:
            assert result.status_code == 200, result.text
            (row,) = result.json()["responses"][0]["graph_results"]["matches"]["rows"]
            assert row["local"]["key"] == row["b"]["key"] == "destination"
            assert row["local"]["document"] == {"body": "wrong table", "_artifacts": {}}
            assert row["missing"] is None
            assert marker in str(row["b"]["document"]["_artifacts"]["brief"])
        else:
            assert result.status_code == 403, result.text
            assert marker not in result.text
        optional_target(allowed)
        junction(allowed, remote=True)
        for projection in ("_artifacts.brief", "_artifacts"):
            response = walk(["body", projection])
            if allowed:
                assert response.status_code == 200, response.text
                (node,) = response.json()["responses"][0]["graph_results"]["walk"][
                    "nodes"
                ]
                assert node["key"] == "destination"
                assert marker in str(
                    node["document"].get("_artifacts", {}).get("brief")
                ), node
                assert "source" not in node["document"]
            else:
                assert response.status_code == 403, response.text
                assert marker not in response.text

    # An inherited key remains valid when its owner loses permission on
    # the producer input. Only the remote artifact projection must close.
    keys = f"/auth/v1/users/{reader}/api-keys"
    inherited = api.post(keys, {"name": "remote-target"})

    def check_key(allowed):
        api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
        public = walk(["body"])
        assert public.status_code == 200, public.text
        assert "public destination" in public.text and marker not in public.text
        protected = walk(["body", "_artifacts.brief"])
        if allowed:
            assert protected.status_code == 200 and marker in protected.text
        else:
            assert protected.status_code == 403, protected.text
            assert (
                marker not in protected.text and '"graph_results"' not in protected.text
            )
        optional_target(allowed)
        junction(allowed, remote=True)

    def public_ready():
        response = walk(["body"])
        if response.status_code == 503:
            error = response.json()
            if (
                error.get("code") == "index_rebuilding"
                and error.get("retryable") is True
            ):
                return False
        response.raise_for_status()
        return "public destination" in response.text and marker not in response.text

    # Only wait for initial publication and public graph readiness, before
    # changing grants. Every protected request gets a single attempt.
    assert _wait_until(
        _statement_containing(api, "links", "middle", "bridge", bridge_marker)
    )
    assert _wait_until(public_ready, timeout=60)
    check(True)
    check_key(True)
    junction(True)
    permissions = f"/auth/v1/users/{reader}/permissions"
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.delete(permissions + "?resource=bridge_inputs&resourceType=table")
    _as(api, reader, reader)
    junction(False)
    assert marker in str(api.get(path)["_artifacts"]["brief"])
    api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
    junction(False)
    assert marker in str(api.get(path)["_artifacts"]["brief"])
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.post(
        permissions,
        {"resource": "bridge_inputs", "resource_type": "table", "type": "read"},
    )
    assert (
        api.request_raw(
            "DELETE", permissions + "?resource=inputs&resourceType=table"
        ).status_code
        == 204
    )
    check(False)
    check_key(False)
    junction(True)
    _restart_artifact_cluster(api)
    check(False, cold=True)
    junction(True)
    check_key(False)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    if isinstance(api, _ReplicatedArtifactApi):
        # The producer may still rebuild while this reader has no source
        # grant. Require the recovered notice path to replace the old
        # publication before testing both forms of access again.
        previous = marker
        marker = "restricted aurora"
        api.batch_write(
            "inputs",
            {
                "inserts": {"secret": {"title": marker, "org": "allowed"}},
                "sync_level": "full_index",
            },
        )
        assert _wait_until(
            _statement_containing(
                api, "targets", "destination", "brief", marker, absent=(previous,)
            ),
            timeout=60,
        )
        check(False)
        check_key(False)
        _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.post(
        permissions, {"resource": "inputs", "resource_type": "table", "type": "read"}
    )
    check(True)
    check_key(True)
    # Revoke the key itself while leaving the owner's restored grants in place.
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.delete(f"{keys}/{inherited['key_id']}")
    api.s.headers["Authorization"] = f"Bearer {inherited['encoded']}"
    revoked = walk(["body", "_artifacts.brief"])
    assert revoked.status_code == 401, revoked.text
    assert marker not in revoked.text and '"graph_results"' not in revoked.text
    _as(api, reader, reader)
    optional_target(True)

    # A matching row filter is insufficient for a retained publication.
    policy = f"/auth/v1/users/{reader}/row-filters/inputs"
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.put(policy, {"term": {"org": "allowed"}})
    check(False)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    assert api.request_raw("DELETE", policy).status_code == 204
    check(True)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-raft", "encrypted-volume"], indirect=True
)
@pytest.mark.parametrize(
    "regrant,ranked",
    [
        pytest.param(False, False, id="revoked"),
        pytest.param(True, False, id="regranted"),
        pytest.param(False, True, id="ranked-revoked"),
        pytest.param(True, True, id="ranked-regranted"),
    ],
)
def test_retrieval_rechecks_grant_after_model_call(
    request,
    derived_artifact_auth_api,
    regrant,
    ranked,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    _exercise_retrieval_revocation(
        derived_artifact_auth_api, regrant, ranked, echo_generator, request
    )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-quepaxa"], indirect=True
)
@pytest.mark.parametrize("regrant", [False, True], ids=["revoked", "regranted"])
@pytest.mark.parametrize("ranked", [False, True], ids=["direct", "ranked"])
def test_quepaxa_retrieval_revocation(
    request,
    derived_artifact_auth_api,
    regrant,
    ranked,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    _exercise_retrieval_revocation(
        derived_artifact_auth_api, regrant, ranked, echo_generator, request
    )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-raft", "encrypted-quepaxa"], indirect=True
)
def test_implicit_asset_rechecks_generated_answer_grants(
    request,
    derived_artifact_auth_api,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    _exercise_retrieval_revocation(
        derived_artifact_auth_api,
        regrant=False,
        ranked=True,
        generator=echo_generator,
        request=request,
        implicit=True,
    )


def _retrieval_ingress(api):
    # Basic accounts and their policies belong to the serving listener.
    # Write the source through voter 4, then exercise voter 5's reader.
    if isinstance(api, _ReplicatedArtifactApi):
        ingress = AuthApi(api._server.data_api_urls[1], api._server)
        _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
        return ingress
    return api


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-raft", "encrypted-quepaxa"], indirect=True
)
def test_shuffle_join_rechecks_right_row_grants(
    derived_artifact_auth_api: AuthApi,
    inference_reranker_server,
    echo_generator,  # noqa: F811 - imported pytest fixture
    request,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for table in ("join_orders", "join_customers"):
        api.create_table(table, {"num_shards": NUM_SHARDS})
    customers = {
        "1000-first": {"tier": "gold", "title": secrets.token_hex(24)},
        "f000-last": {"tier": "silver", "title": secrets.token_hex(24)},
    }
    # Whichever side loses access, the second line must rerank an
    # independently readable table. Only the buffered join uses both.
    for customer in customers.values():
        customer["body"] = "shipment"
    # The non-projected lane restriction retains 72 rows, above the
    # 64-row shuffle threshold, evenly split between the two customers.
    orders = {
        f"{i * 819:04x}-order": {
            "customer": "1000-first" if i % 2 else "f000-last",
            "body": "shipment",
            "lane": "hidden" if i % 20 < 2 else "open",
        }
        for i in range(80)
    }
    for table, rows in (("join_customers", customers), ("join_orders", orders)):
        api.batch_write(table, {"inserts": rows, "sync_level": "full_text"})

    ingress = _retrieval_ingress(api)
    for user in ("join_reader", "join_control"):
        _create_user(
            ingress, user, [("join_orders", "read"), ("join_customers", "read")]
        )
    query = {
        "full_text_search": {"field": "body", "match": "shipment"},
        "fields": ["body"],
        "limit": 128,
        "profile": True,
        "join": {
            "right_table": "join_customers",
            "join_type": "inner",
            "strategy_hint": "shuffle",
            "on": {"left_field": "customer", "right_field": "_id", "operator": "eq"},
            "right_fields": ["tier", "title"],
        },
    }

    joined = {key: customers[order["customer"]] for key, order in orders.items()}

    def check(user, tier=None, *, lane=None):
        _as(ingress, user, user)

        def read():
            response = ingress.request_raw(
                "POST", "/tables/join_orders/query", json=query, timeout=30
            )
            if _setup_unavailable(response) is not None:
                return None
            assert response.status_code == 200, response.status_code
            return response

        result = _wait_until(read)
        assert result is not None
        check_join(result, tier, lane)

    def check_join(result, tier, lane):
        response = result.json()["responses"][0]
        profile = response["profile"]["join"]
        assert profile["distributed_execution"] is True
        assert profile["strategy_used"] == "shuffle"
        attempts = profile["worker_attempts"]
        assert attempts and all(
            isinstance(item["worker_group_id"], int) for item in attempts
        )
        hits = response["hits"]["hits"]
        assert len(hits) == int(profile["rows_matched"])
        check_hits(result, hits, tier, lane)

    def expected_join(tier, lane=None):
        return {
            key: (customer["tier"], customer["title"])
            for key, customer in joined.items()
            if (tier is None or customer["tier"] == tier)
            and (lane is None or orders[key]["lane"] == lane)
        }

    def check_hits(result, hits, tier, lane=None):
        expected = expected_join(tier, lane)
        assert len(hits) == len(expected)
        assert {
            hit["_id"]: (
                hit["_source"]["join_customers.tier"],
                hit["_source"]["join_customers.title"],
            )
            for hit in hits
        } == expected
        if lane is not None:
            for key, order in orders.items():
                if order["lane"] != lane:
                    assert key not in result.text
        for customer in customers.values():
            if tier is not None and customer["tier"] != tier:
                assert customer["title"] not in result.text

    check("join_reader")
    policy = "/auth/v1/users/join_reader/row-filters/join_customers"
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
    credentials = "/auth/v1/users/join_reader/api-keys"
    token = ingress.post(credentials, {"name": "shuffle"})
    server = inference_reranker_server

    def buffered(*, rerank_right=False):
        lines = [
            {"table": "join_orders", **query},
            {
                "table": "join_customers" if rerank_right else "join_orders",
                "full_text_search": query["full_text_search"],
                "fields": ["body"],
                "profile": True,
                "limit": 1,
                "reranker": {
                    "provider": "antfly",
                    "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                    "url": server.url,
                    "field": "body",
                },
            },
        ]
        return requests.post(
            ingress.url + "/query",
            headers={
                "Authorization": f"Bearer {token['encoded']}",
                "Content-Type": "application/x-ndjson",
            },
            data="".join(json.dumps(line) + "\n" for line in lines),
            timeout=30,
        )

    def check_buffered(tier, *, lane=None, rerank_right=False):
        result = buffered(rerank_right=rerank_right)
        assert result.status_code == 200, result.text
        check_join(result, tier, lane)
        _, ranked = result.json()["responses"]
        assert ranked["profile"]["reranker"]["documents_reranked"] > 0
        assert ranked["hits"]["hits"][0]["_source"]["body"] == "shipment"
        return result

    private = (
        '"worker_attempts"',
        '"rows_matched"',
        '"join_customers.tier"',
        "shipment",
        *orders,
        *(customer["title"] for customer in customers.values()),
    )

    def deny_during_reply(change, statuses, *, rerank_right=False):
        changed = threading.Event()

        def interrupt():
            server.before_reply = None
            change()
            changed.set()

        server.before_reply = interrupt
        try:
            blocked = buffered(rerank_right=rerank_right)
        finally:
            server.before_reply = None
        assert changed.is_set(), blocked.status_code
        _assert_query_withheld(blocked, private, statuses)
        return blocked

    # Keep the same bearer and both table grants. Change only the left
    # row policy while the unrelated customer rerank is awaiting a reply.
    left = "/auth/v1/users/join_reader/row-filters/join_orders"
    check_buffered(None, rerank_right=True)
    revoked = deny_during_reply(
        lambda: ingress.put(left, {"term": {"lane": "open"}}),
        (403,),
        rerank_right=True,
    )
    narrowed = check_buffered(None, lane="open", rerank_right=True)
    check("join_reader", lane="open")
    check("join_control")
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
    ingress.delete(left)
    restored = check_buffered(None, rerank_right=True)
    _record_revocation(request, "shuffle-left", revoked, narrowed, restored)

    def replace_and_restore():
        ingress.put(policy, {"term": {"tier": "silver"}})
        ingress.put(policy, {"term": {"tier": "gold"}})

    ingress.put(policy, {"term": {"tier": "gold"}})
    check_buffered("gold")
    replaced = deny_during_reply(replace_and_restore, (403,))

    def check_isolation(tier):
        check_buffered(tier)
        check("join_reader", tier)
        check("join_control")
        check("join_reader", tier)

    check_isolation("gold")
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
    ingress.put(policy, {"term": {"tier": "silver"}})
    check_isolation("silver")

    # The model sees a title projected from the right side. Change only
    # that side's filter before its reply, leaving both read grants intact.
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)

    def joined_answer(tier, *, replace=None, stream=False):
        answer = secrets.token_hex(24)
        prompts = []

        def reply(payload):
            prompt = json.dumps(payload["messages"])
            prompts.append(
                {c["tier"] for c in customers.values() if c["title"] in prompt}
            )
            if replace is not None:
                ingress.put(policy, {"term": {"tier": replace}})
            return json.dumps(
                {
                    "choices": [{"message": {"role": "assistant", "content": answer}}],
                    "usage": {"prompt_tokens": 20, "completion_tokens": 10},
                }
            ).encode()

        echo_generator.reply = reply
        result = requests.post(
            ingress.url + "/agents/retrieval",
            headers={"Authorization": f"Bearer {token['encoded']}"},
            json={
                "query": "find shipment titles",
                "stream": stream,
                "generator": {
                    "provider": "openai",
                    "model": "gpt-4.1",
                    "url": echo_generator.url,
                    "api_key": "fixture-key",
                },
                "steps": {"generation": {}},
                "queries": [{"table": "join_orders", **query}],
            },
            timeout=30,
        )
        assert prompts == [{tier}] and not echo_generator.errors, result.status_code
        if replace is None:
            assert result.status_code == 200
            page = result.json()
            assert page["generation"] == answer
            check_hits(result, page["hits"], tier)
        elif stream:
            # Only the previously admitted hits may precede the terminal
            # refusal. No generated text or newly visible row may follow.
            _assert_revoked_stream(result, expected_join(tier))
            assert answer not in result.text
            for customer in customers.values():
                if customer["tier"] != tier:
                    assert customer["title"] not in result.text
        else:
            _assert_query_withheld(result, (*private, answer))
        return result

    withheld = joined_answer("silver", replace="gold")
    fresh = joined_answer("gold")
    interrupted = joined_answer("gold", replace="silver", stream=True)
    recovered = joined_answer("silver")
    _record_revocation(
        request, "shuffle-generation", withheld, fresh, interrupted, recovered
    )

    # Keep the reader's grants and right-hand filter unchanged. Withdrawing
    # only the credential must also withhold the already-buffered first line.
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
    withdrawn = deny_during_reply(
        lambda: ingress.delete(f"{credentials}/{token['key_id']}"), (401, 403)
    )
    before = server.requests_received
    retry = buffered()
    _assert_query_withheld(retry, private, (401,))
    assert server.requests_received == before
    check("join_reader", "silver")
    _as(ingress, "admin", AUTH_BOOTSTRAP_PASSWORD)
    ingress.delete(policy)
    check("join_reader")
    _record_revocation(request, "shuffle-regrant", replaced)
    _record_revocation(request, "shuffle-key", withdrawn, retry)


def _exercise_retrieval_revocation(
    api, regrant, ranked, generator, request, *, implicit=False
):
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("answers", {"num_shards": 1})
    marker = "restricted nebula"
    document = {"title": marker, "body": marker}
    query = {
        "table": "answers",
        "full_text_search": {"query": "body:nebula"},
        "limit": 5,
    }
    resource = "answers"
    grants = [("answers", "read")]
    if ranked:
        # The public body does not match. Only a foreign artifact dependency
        # determines membership, and the reader keeps access to the hit itself.
        resource = "answer_sources"
        grants.append((resource, "read"))
        api.create_table(resource, {"num_shards": NUM_SHARDS})
        api.batch_write(
            resource,
            {"inserts": {"origin": {"title": marker}}, "sync_level": "full_index"},
        )
        brief = _enrichment(
            generator,
            {
                "source": {
                    "document": {"table": resource, "key_from": "/source"},
                    "fields": ["title"],
                }
            },
        )
        if implicit:
            brief["full_text_index"] = True
        api.put("/tables/answers/artifacts/brief/enrichment", brief)
        if not implicit:
            create_index_with_retry(
                api,
                "answers",
                "brief_search",
                {
                    "type": "full_text",
                    "sources": [{"artifact": "brief", "field": "statement"}],
                },
            )
            query["full_text_index"] = "brief_search"
        document = {
            "title": "visible result",
            "body": "visible result",
            "source": "origin",
        }
        query.update(
            full_text_search={"field": "statement", "match": "nebula"},
            fields=["body"],
        )
    ingress = _retrieval_ingress(api)
    api.batch_write(
        "answers",
        {
            "inserts": {"doc:a": document},
            "sync_level": "enrichments" if ranked else "full_index",
        },
    )
    if ranked:
        if isinstance(api, _ReplicatedArtifactApi):
            # Observe the replicated statement at the second ingress before
            # checking the independent local full-text projection.
            assert _wait_until(
                _statement_containing(ingress, "answers", "doc:a", "brief", marker)
            )
        readiness = {"empty": 0}

        def published():
            response = ingress.request_raw(
                "POST",
                "/tables/answers/query",
                json={k: v for k, v in query.items() if k != "table"},
                timeout=15,
            )
            # This is the admin's pre-grant publication check. The reader's
            # revocation checks below never retry a protected response.
            reason = _setup_unavailable(response)
            if reason:
                readiness[reason] = readiness.get(reason, 0) + 1
                return None
            response.raise_for_status()
            hits = response.json()["responses"][0]["hits"]["hits"]
            if not hits:
                readiness["empty"] += 1
            return hits

        hits = _wait_until(published)
        if not hits and isinstance(api, _ReplicatedArtifactApi):
            import re

            # Keep source rows, prompts and credentials out of test diagnostics.
            failures = sorted(
                set(
                    re.findall(
                        r"(?:err=|failed: |will retry: )([A-Z][A-Za-z0-9]+)",
                        api._server.debug_logs(),
                    )
                )
            )
            pytest.fail(
                f"ranked publication unavailable, {readiness}, generator calls={len(generator.inputs)}, worker errors={failures}"
            )
        assert hits and len(hits) == 1, generator.inputs
        if implicit:
            assert hits[0]["_id"] == "af1:asset:" + _artifact_identity("doc:a", "brief")
        expected_prompt = "id=" + hits[0]["_id"]
    else:
        expected_prompt = marker
    api = ingress
    reader = "answer_reader"
    _create_user(api, reader, grants)
    permissions = f"/auth/v1/users/{reader}/permissions"
    answer = "classified generated answer"
    revoke = threading.Event()
    removed = threading.Event()

    def grant():
        api.post(
            permissions,
            {"resource": resource, "resource_type": "table", "type": "read"},
        )

    def reply(payload):
        assert expected_prompt in json.dumps(payload)
        if revoke.is_set():
            result = api.request_raw(
                "DELETE", permissions + f"?resource={resource}&resourceType=table"
            )
            assert result.status_code == 204, result.text
            # An identical grant at a newer revision can admit a fresh
            # request, but cannot authorize this model call retroactively.
            if regrant:
                grant()
            removed.set()
        return json.dumps(
            {
                "choices": [{"message": {"role": "assistant", "content": answer}}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10},
            }
        ).encode()

    generator.reply = reply

    def run(stream=False, *, bearer=None):
        return requests.post(
            api.url + "/agents/retrieval",
            auth=(reader, reader) if bearer is None else None,
            headers=bearer,
            json={
                "query": "find nebula",
                "stream": stream,
                "generator": {
                    "provider": "openai",
                    "model": "gpt-4.1",
                    "url": generator.url,
                    "api_key": "fixture-key",
                },
                "steps": {"generation": {}},
                "queries": [query],
            },
            stream=stream,
            timeout=30,
        )

    hit_id = hits[0]["_id"] if ranked else "doc:a"
    private = (answer, marker, "doc:a", document["body"], hit_id)

    def check_blocked(response, stream, *, deleted_key=False):
        if stream:
            _assert_revoked_stream(response, [hit_id])
            assert answer not in response.text
        else:
            _assert_query_withheld(
                response, private, (401, 403) if deleted_key else (403,)
            )

    accepted = run()
    assert accepted.status_code == 200, (accepted.text, generator.errors)
    assert accepted.json()["generation"] == answer
    revoke.set()
    denied = run()
    assert removed.is_set(), (denied.text, generator.errors)
    check_blocked(denied, False)

    if ranked:
        if not regrant:
            _as(api, reader, reader)
            try:
                public = api.get("/tables/answers/documents/doc:a?fields=body")
                assert public["body"] == document["body"]
                forbidden = api.request_raw(
                    "POST",
                    "/tables/answers/query",
                    json={k: v for k, v in query.items() if k != "table"},
                )
                _assert_query_withheld(forbidden, private)
            finally:
                _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)

    # A stream may already have delivered an authorized hit. Revocation
    # during generation must stop the next handoff even after HTTP 200.
    if not regrant:
        grant()
    removed.clear()
    with run(stream=True) as events:
        check_blocked(events, True)
        assert removed.is_set(), generator.errors

    revoke.clear()
    if not regrant:
        grant()
    fresh = run()
    assert fresh.status_code == 200, (fresh.text, generator.errors)
    assert fresh.json()["generation"] == answer
    _record_revocation(request, "generation", denied, events)

    # Keep the owner's grants unchanged. Withdrawing just the credential
    # after model dispatch must also stop delivery, even after an SSE hit.
    keys = f"/auth/v1/users/{reader}/api-keys"
    if not regrant:
        for stream in (False, True):
            token = api.post(keys, {"name": f"generation-{stream}"})
            bearer = {"Authorization": f"Bearer {token['encoded']}"}
            dispatched = []

            def withdraw(payload):
                dispatched.append(True)
                result = reply(payload)
                api.delete(f"{keys}/{token['key_id']}")
                return result

            generator.reply = withdraw
            with run(stream, bearer=bearer) as blocked:
                check_blocked(blocked, stream, deleted_key=True)
                assert dispatched == [True] and not generator.errors, generator.errors
            with run(stream, bearer=bearer) as retry:
                _assert_query_withheld(retry, private, (401,))
            assert dispatched == [True]
            generator.reply = reply
            assert run().json()["generation"] == answer
            step = "generation-stream-key" if stream else "generation-key"
            _record_revocation(request, step, blocked, retry)

    else:
        # The inherited key stays valid, but the replaced grant cannot
        # authorize the answer generated under the previous revision.
        token = api.post(keys, {"name": "generation-regrant"})
        bearer = {"Authorization": f"Bearer {token['encoded']}"}
        revoke.set()
        replaced = []
        for stream in (False, True):
            removed.clear()
            with run(stream, bearer=bearer) as changed:
                check_blocked(changed, stream)
                assert removed.is_set() and not generator.errors
                replaced.append(changed)
        revoke.clear()
        assert run(bearer=bearer).json()["generation"] == answer
        _record_revocation(request, "generation-regrant", *replaced)

        if ranked:
            # The bearer predates role membership. Keep the key and both
            # table grants intact while narrowing the foreign source alone.
            # The public returned document is still independently readable.
            owner = f"/auth/v1/users/{reader}"
            role = "role:answer-source"
            policy = f"/auth/v1/subjects/{role}/row-filters/{resource}"
            roles = f"{owner}/roles"
            observer = "answer_observer"
            _create_user(api, observer, grants)

            def join_role():
                api.post(roles, {"role": role})

            def leave_role():
                api.delete(f"{roles}?role={quote(role, safe='')}")

            def restrict_role():
                api.put(policy, {"term": {"title": "different"}})

            def check_change(step, restrict, restore, stream):
                restrictions = []

                def restrict_source(payload):
                    result = reply(payload)
                    restrict()
                    restrictions.append(True)
                    return result

                def replace_source(payload):
                    # Restoring the exact inherited policy before delivery must
                    # not resurrect a model response from a previous revision.
                    result = restrict_source(payload)
                    restore()
                    return result

                generator.reply = restrict_source
                with run(stream, bearer=bearer) as restricted:
                    check_blocked(restricted, stream)
                assert restrictions == [True] and not generator.errors, generator.errors
                assert api.get(roles) == [role]
                assert api.get(f"{owner}/row-filters") == []
                public = requests.get(
                    api.url + "/tables/answers/documents/doc:a?fields=body",
                    headers=bearer,
                    timeout=15,
                )
                assert public.status_code == 200, public.text
                assert public.json()["body"] == document["body"]
                # Both credential paths must stop before another model call.
                for headers in (bearer, None):
                    check_blocked(run(bearer=headers), False)
                assert restrictions == [True] and not generator.errors, generator.errors
                # The same ranked source remains visible to another reader.
                visible = requests.post(
                    api.url + "/tables/answers/query",
                    auth=(observer, observer),
                    json={k: v for k, v in query.items() if k != "table"},
                    timeout=15,
                )
                assert visible.status_code == 200, visible.text
                other_hits = visible.json()["responses"][0]["hits"]["hits"]
                assert [hit["_id"] for hit in other_hits] == [hits[0]["_id"]]
                restore()
                generator.reply = replace_source
                restrictions.clear()
                with run(stream, bearer=bearer) as changed:
                    check_blocked(changed, stream)
                assert restrictions == [True] and not generator.errors, generator.errors
                generator.reply = reply
                assert run(bearer=bearer).json()["generation"] == answer
                _record_revocation(
                    request, step + ("-stream" if stream else ""), restricted, changed
                )

            join_role()
            assert api.get(roles) == [role]
            assert run(bearer=bearer).json()["generation"] == answer
            for stream in (False, True):
                check_change(
                    "role-filter", restrict_role, lambda: api.delete(policy), stream
                )

            # Now keep the role filter fixed. Membership alone changes while
            # a response is pending, including a join/leave in one model call.
            restrict_role()
            leave_role()
            assert run(bearer=bearer).json()["generation"] == answer
            for stream in (False, True):
                check_change("membership", join_role, leave_role, stream)
                assert api.get(roles) == []


def _retrieval_task_rpc(ingress, reader, method, **params):
    version = "2026-07-28"
    headers = {"Mcp-Protocol-Version": version, "Mcp-Method": method}
    if method == "tools/call":
        headers["Mcp-Name"] = "retrieval"
        params["name"] = "retrieval"
    params["_meta"] = {
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientCapabilities": {
            "extensions": {"io.modelcontextprotocol/tasks": {}}
        },
    }
    response = requests.post(
        ingress.url.removesuffix("/db/v1") + "/mcp/v1",
        headers=headers,
        auth=(reader, reader),
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        timeout=30,
    )
    assert response.status_code == 200
    envelope = response.json()
    assert envelope["id"] == 1 and envelope["jsonrpc"] == "2.0"
    return envelope


def _retrieval_task(ingress, reader, arguments, *, regranted=None):
    created = _retrieval_task_rpc(ingress, reader, "tools/call", arguments=arguments)
    task = created["result"]
    assert task["resultType"] == "task"
    task_id = task["taskId"]
    assert task_id.startswith("retrieval:rsj_")

    if regranted is not None:
        # Do not poll while the test provider is between DELETE and POST.
        # The assertion below concerns the *completed* result after regrant.
        assert regranted.wait(timeout=30)

    def completed():
        poll = _retrieval_task_rpc(ingress, reader, "tasks/get", taskId=task_id)
        status = poll["result"]
        assert status["taskId"] == task_id and status["resultType"] == "complete"
        if status["status"] == "working":
            assert "result" not in status
            return None
        assert status["status"] == "completed"
        return status["result"]

    result = _wait_until(completed, timeout=30)
    assert result
    return task_id, result


@pytest.mark.e2e_resource("antfly_process")
def test_passage_generation_rechecks_source_grant(
    request,
    passage_artifact_api,
    echo_generator,  # noqa: F811 - shared with the server fixture
):
    api = passage_artifact_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("answers", {"num_shards": 1})
    body = "Meet at the nebula station"
    title = "Unselected passage metadata"
    api.batch_write(
        "answers",
        {
            "inserts": {"doc:a": {"title": title, "body": body}},
            "sync_level": "full_index",
        },
    )
    ingress = _retrieval_ingress(api)
    reader = "passage_reader"
    _create_user(ingress, reader, [("answers", "read")])
    permissions = f"/auth/v1/users/{reader}/permissions"
    revoke = threading.Event()
    calls = []
    answer = "Meet at the station"

    regranted = threading.Event()

    def remove_read():
        removed = ingress.request_raw(
            "DELETE", permissions + "?resource=answers&resourceType=table"
        )
        assert removed.status_code == 204

    def grant_read():
        ingress.post(
            permissions,
            {"resource": "answers", "resource_type": "table", "type": "read"},
        )

    def reply(payload):
        # Do not retain payloads or credentials in the evidence.
        module = payload["memory_module"]
        assert module["model"] == "lab/m" and module["embedder"] == "lab/e"
        assert module["passages"] == [{"id": "0", "text": body}]
        assert title not in json.dumps(payload)
        calls.append(revoke.is_set())
        if revoke.is_set():
            remove_read()
            grant_read()
            regranted.set()
        return json.dumps(
            {
                "choices": [{"message": {"role": "assistant", "content": answer}}],
                "memory_diagnostics": {
                    "model": "lab/m",
                    "embedder": "lab/e",
                    "abstained": False,
                },
                "citations": [
                    {
                        "passage_id": "0",
                        "start_byte": 12,
                        "end_byte": 18,
                        "text": "nebula",
                    }
                ],
            }
        ).encode()

    echo_generator.reply = reply

    arguments = {
        "query": "Where do we meet?",
        "queries": [
            {
                "table": "answers",
                "full_text_search": {"query": "body:nebula"},
                "fields": ["body"],
                "limit": 1,
            }
        ],
        "steps": {
            "generation": {
                "generator": {"provider": "antfly", "model": "lab/g"},
                "memory_module": {
                    "model": "lab/m",
                    "embedder": "lab/e",
                    "field": "body",
                    "read_mode": "auto",
                    "max_tokens": 32,
                },
            }
        },
    }

    def run(*, stream=False):
        return requests.post(
            ingress.url + "/agents/retrieval",
            auth=(reader, reader),
            json={**arguments, "stream": stream},
            timeout=30,
        )

    def check_answer(response):
        assert response.status_code == 200, (
            response.status_code,
            echo_generator.errors,
        )
        check_content(response.json())

    def check_content(result):
        assert result["generation"] == answer
        (citation,) = result["memory_citations"]
        assert citation["field"] == "body" and citation["hit_index"] == 0
        assert citation["text"] == "nebula"
        assert (citation["start_byte"], citation["end_byte"]) == (12, 18)

    check_answer(run())
    revoke.set()
    denied = run()
    _assert_query_withheld(denied, [body, title, answer, "memory_citations"])
    streamed = run(stream=True)
    _assert_revoked_stream(streamed, ["doc:a"])
    assert "event: memory_citations" not in streamed.text
    assert answer not in streamed.text
    revoke.clear()
    fresh = run()
    check_answer(fresh)
    _record_revocation(request, "passage-regrant", denied, streamed, fresh)

    # The MCP task runs under its stored delegation on a background worker.
    # Revoke access to a published result, then cross a grant change during
    # generation. The latter must leave a failed job with no usable payload.
    task_id, permitted = _retrieval_task(ingress, reader, arguments)
    assert permitted["isError"] is False
    check_content(permitted["structuredContent"])
    remove_read()
    hidden = _retrieval_task_rpc(ingress, reader, "tasks/get", taskId=task_id)
    assert hidden["error"]["code"] == -32602 and "result" not in hidden
    assert "unknown task" in hidden["error"]["message"]
    forbidden = [body, title, answer, "memory_citations", "doc:a"]
    assert all(marker not in json.dumps(hidden) for marker in forbidden)
    grant_read()

    regranted.clear()
    revoke.set()
    changed_id, changed = _retrieval_task(
        ingress, reader, arguments, regranted=regranted
    )
    assert changed["isError"] is True
    failed = changed["structuredContent"]
    assert failed["state"] == "failed" and "result" not in failed
    assert failed["last_error"] in ("Forbidden", "authorization_revoked")
    assert all(marker not in json.dumps(changed) for marker in forbidden)
    revoke.clear()

    new_id, current = _retrieval_task(ingress, reader, arguments)
    assert len({task_id, changed_id, new_id}) == 3
    assert current["isError"] is False
    check_content(current["structuredContent"])
    assert calls == [False, True, True, False, False, True, False]

    # A job without a passage module uses the ordinary generation chain.
    # It must use the configured node connection too, without a URL in the
    # task or a request-scoped client credential.
    ordinary = []

    def plain_reply(payload):
        assert payload.get("memory_module") is None
        assert title not in json.dumps(payload)
        ordinary.append(True)
        return json.dumps(
            {"choices": [{"message": {"role": "assistant", "content": answer}}]}
        ).encode()

    echo_generator.reply = plain_reply
    generation = arguments["steps"]["generation"]
    plain_id, plain = _retrieval_task(
        ingress,
        reader,
        {
            **arguments,
            "steps": {"generation": {"generator": generation["generator"]}},
        },
    )
    assert plain_id not in (task_id, changed_id, new_id)
    assert plain["isError"] is False
    assert plain["structuredContent"]["generation"] == answer
    assert ordinary == [True]
    assert not echo_generator.errors
    # All three passage task outcomes arrive over HTTP 200. Keep the actual
    # JSON-RPC denial and tool error bits, without any model or task data.
    errors = ":".join(str(int(job["isError"])) for job in (permitted, changed, current))
    request.node.user_properties.extend(
        [
            (
                "query_revocation.passage-task-hidden",
                f"{request.node.name}:{hidden['error']['code']}",
            ),
            (
                "query_revocation.passage-task-generation",
                f"{request.node.name}:{errors}",
            ),
        ]
    )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api",
    ["encrypted-raft", "encrypted-volume", "encrypted-quepaxa"],
    indirect=True,
)
def test_retrieval_rechecks_grant_before_retry_and_fallback(
    request,
    derived_artifact_auth_api,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from helpers import start_http_server

    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("answers", {"num_shards": 1})
    marker = "restricted nebula"
    api.batch_write(
        "answers",
        {
            "inserts": {"doc:a": {"title": marker, "body": marker}},
            "sync_level": "full_index",
        },
    )
    api = _retrieval_ingress(api)
    reader = "answer_reader"
    _create_user(api, reader, [("answers", "read")])
    permissions = f"/auth/v1/users/{reader}/permissions"
    answer = "classified fallback answer"
    calls = []
    regrant = threading.Event()
    keys = f"/auth/v1/users/{reader}/api-keys"
    withdraw = threading.Event()

    class RateLimited(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            prompt = self.rfile.read(int(self.headers["Content-Length"]))
            calls.append(("primary", marker in prompt.decode()))
            if regrant.is_set():
                result = api.request_raw(
                    "DELETE", permissions + "?resource=answers&resourceType=table"
                )
                assert result.status_code == 204, result.text
                api.post(
                    permissions,
                    {"resource": "answers", "resource_type": "table", "type": "read"},
                )
                regrant.clear()
            elif withdraw.is_set():
                api.delete(f"{keys}/{token['key_id']}")
                withdraw.clear()
            body = b'{"error":"rate limit"}'
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def fallback(payload):
        calls.append(("fallback", marker in json.dumps(payload)))
        return json.dumps(
            {"choices": [{"message": {"role": "assistant", "content": answer}}]}
        ).encode()

    echo_generator.reply = fallback

    def run(attempts, *, bearer=None):
        calls.clear()
        generator = {"provider": "openai", "model": "gpt-4.1", "api_key": "fixture-key"}
        return requests.post(
            api.url + "/agents/retrieval",
            auth=(reader, reader) if bearer is None else None,
            headers=bearer,
            json={
                "query": "find nebula",
                "stream": False,
                "chain": [
                    {
                        "generator": {**generator, "url": primary},
                        "condition": "on_rate_limit",
                        "retry": {"max_attempts": attempts, "initial_backoff_ms": 10},
                    },
                    {"generator": {**generator, "url": echo_generator.url}},
                ],
                "steps": {"generation": {}},
                "queries": [
                    {
                        "table": "answers",
                        "full_text_search": {"query": "body:nebula"},
                        "limit": 5,
                    }
                ],
            },
            timeout=30,
        )

    with ThreadingHTTPServer(("127.0.0.1", 0), RateLimited) as server:
        thread = start_http_server(server)
        primary = f"http://127.0.0.1:{server.server_port}/v1"
        try:
            for attempts in (2, 1):
                # Prove the prompt can reach both the retry and fallback.
                accepted = run(attempts)
                assert accepted.status_code == 200, (accepted.text, calls)
                assert accepted.json()["generation"] == answer
                assert calls == [("primary", True)] * attempts + [("fallback", True)]

                # The first 429 arrives after the source grant has changed.
                # Even a successful regrant cannot authorize another handoff.
                regrant.set()
                denied = run(attempts)
                assert not regrant.is_set()
                assert calls == [("primary", True)], (denied.status_code, calls)
                private = (marker, answer, "doc:a")
                _assert_query_withheld(denied, private)
                step = "retry" if attempts > 1 else "fallback"
                _record_revocation(request, f"{step}-regrant", denied)

                # Withdraw only the API key after the first prompt. The owner
                # retains read access, including permission to start a new chain.
                token = api.post(keys, {"name": f"retry-{attempts}"})
                bearer = {"Authorization": f"Bearer {token['encoded']}"}
                withdraw.set()
                denied = run(attempts, bearer=bearer)
                assert not withdraw.is_set()
                assert calls == [("primary", True)], (denied.status_code, calls)
                _assert_query_withheld(denied, private, (401, 403))
                retry = run(attempts, bearer=bearer)
                _assert_query_withheld(retry, private, (401,))
                assert calls == []
                assert run(attempts).json()["generation"] == answer
                _record_revocation(request, f"{step}-key", denied, retry)
        finally:
            server.shutdown()
            thread.join(timeout=5)


def _check_lineage_jobs(ingress):
    """Job bounds and cursors cover a range even when a single row is visible."""
    admin = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    reader = "job_reader"
    _create_user(ingress, reader, [("people", "read"), ("orgs", "read")])
    marker = "private-maintenance-bound"
    queued = []
    for path, field in (
        ("artifacts/brief/reprocess-jobs", "from_key"),
        ("repair/jobs", "cursor"),
    ):
        url = f"{ingress.url}/tables/people/{path}"
        response = requests.post(
            url, json={"advance": False, field: marker}, auth=admin, timeout=30
        )
        assert response.status_code == 202
        job = response.json()
        assert job["phase"] == "queued" and job[field] == marker
        assert "owner_table_id" not in job
        queued.append((f"{url}/{job['job_id']}", field))

    def check(user, phase=None):
        for url, field in queued:
            response = requests.get(url, auth=(user, user), timeout=30)
            if phase is None:
                assert response.status_code == 404
                for private in (marker, '"job_id"', '"phase"', '"remaining_failures"'):
                    assert private not in response.text
            else:
                assert response.status_code == 200
                job = response.json()
                assert job["phase"] == phase and job[field] == marker
                assert "owner_table_id" not in job

    check(reader, "queued")
    check("observer")  # Has both grants, but sees only one destination tenant.
    check("people_only")  # Has no grant on the producer.
    permissions = f"/auth/v1/users/{reader}/permissions"
    removed = ingress.request_raw(
        "DELETE", permissions + "?resource=orgs&resourceType=table"
    )
    assert removed.status_code == 204
    check(reader)
    for url, _ in queued:
        cancelled = requests.post(url + "/cancel", json={}, auth=admin, timeout=30)
        assert cancelled.status_code == 200
        assert cancelled.json()["phase"] == "cancelled"
        assert "owner_table_id" not in cancelled.json()
    check(reader)
    ingress.post(
        permissions,
        {"resource": "orgs", "resource_type": "table", "type": "read"},
    )
    check(reader, "cancelled")


def _check_lineage_manifests(ingress, *, moved, statement):
    """Exercise both manifest views on the listener serving the row policy."""
    subject = ingress.url + "/tables/people/documents/person"
    listing = subject + "/artifacts"
    named = listing + "/brief"
    artifact_id = "af1:asset:" + _artifact_identity("person", "brief")
    reader = ("observer", "observer")

    def withheld(response, status):
        assert response.status_code == status
        for marker in (
            artifact_id,
            '"document_id"',
            '"artifact_id"',
            '"artifact_name"',
            '"artifacts"',
            '"source_fingerprint"',
            '"manifest_json"',
            '"state_json"',
            statement,
        ):
            assert marker not in response.text

    if not moved:
        # This reader sees the destination but lacks the producer's orgs grant.
        limited = ("people_only", "people_only")
        public = requests.get(
            subject, params={"fields": "body"}, auth=limited, timeout=30
        )
        assert public.status_code == 200 and public.json() == {"body": "subject"}
        withheld(requests.get(named, auth=limited, timeout=30), 404)
        empty = requests.get(listing, auth=limited, timeout=30)
        assert empty.status_code == 200
        assert empty.json() == {"document_id": "person", "artifacts": []}

    for url in (named, listing):
        summary = requests.get(url, auth=reader, timeout=30)
        if moved:
            # The same row now belongs to another tenant. Check that a real
            # refreshed asset is present, so a storage miss cannot pass.
            withheld(summary, 404)
            visible = requests.get(
                url,
                params={"detail": "raw"},
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=30,
            )
        else:
            visible = summary
            withheld(
                requests.get(url, params={"detail": "raw"}, auth=reader, timeout=30),
                403,
            )
        assert visible.status_code == 200
        payload = visible.json()
        assert payload["document_id"] == "person"
        if url == listing:
            (item,) = payload["artifacts"]
        else:
            item = payload
        assert item["document_id"] == "person"
        assert item["artifact_name"] == "brief"
        assert item["artifact_id"] == artifact_id
        if moved:
            assert statement in json.loads(item["manifest_json"])["statement"]
        else:
            assert "manifest_json" not in item and "state_json" not in item
            assert statement not in visible.text


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api",
    ["encrypted-raft", "encrypted-volume", "encrypted-quepaxa"],
    indirect=True,
)
@pytest.mark.parametrize("change", ["regrant", "withdraw-key", "move-row"])
def test_lineage_wait_loses_admission(
    change,
    derived_artifact_auth_api: AuthApi,
    echo_generator,  # noqa: F811
    monkeypatch,
):
    """A timeout and a completed refresh both carry private source identifiers."""
    from concurrent.futures import ThreadPoolExecutor

    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    for name in ("orgs", "people"):
        api.create_table(name, {"num_shards": 1})
    ingress = _retrieval_ingress(api)
    _create_user(ingress, "observer", [("people", "read"), ("orgs", "read")])
    moved = change == "move-row"
    if moved:
        _create_user(ingress, "people_only", [("people", "read")])
        ingress.put(
            "/auth/v1/users/observer/row-filters/people",
            {"term": {"tenant": "original"}},
        )
    source = "org-confidential"
    initial = "Original private organization"
    updated = "Replacement private organization"
    api.batch_write(
        "orgs", {"inserts": {source: {"title": initial}}, "sync_level": "full_index"}
    )
    api.put(
        "/tables/people/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "org": {
                    "document": {"table": "orgs", "key_from": "/ref"},
                    "fields": ["title"],
                }
            },
        ),
    )
    subject = {"body": "subject", "ref": source, "tenant": "original"}
    api.batch_write(
        "people",
        {"inserts": {"person": subject}, "sync_level": "enrichments"},
    )
    assert _wait_until(
        _statement_containing(api, "people", "person", "brief", initial), timeout=60
    )
    keys = "/auth/v1/users/observer/api-keys"
    withdraw_key = change == "withdraw-key"
    if withdraw_key:
        token = ingress.post(keys, {"name": "lineage"})
    path = ingress.url + "/tables/people/documents/person/artifacts/brief/dependencies"

    def dependencies(wait_ms, *, owner=False):
        bearer = withdraw_key and not owner
        credentials = (
            ("admin", AUTH_BOOTSTRAP_PASSWORD)
            if moved and owner
            else ("observer", "observer")
        )
        return requests.get(
            path,
            auth=None if bearer else credentials,
            headers={"Authorization": f"Bearer {token['encoded']}"} if bearer else None,
            params={"freshness": "require_current", "wait_timeout_ms": wait_ms},
            timeout=30,
        )

    fresh = dependencies(5000)
    assert fresh.status_code == 200 and source in fresh.text, fresh.text
    if moved:
        _check_lineage_manifests(ingress, moved=False, statement=initial)
        _check_lineage_jobs(ingress)
    started = threading.Event()
    resume = threading.Event()
    reply = echo_generator.reply

    def pause_refresh(body):
        response = reply(body)
        if updated.encode() in response:
            started.set()
            assert resume.wait(30), "refresh never released"
        return response

    monkeypatch.setattr(echo_generator, "reply", pause_refresh)
    permissions = "/auth/v1/users/observer/permissions"
    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            api.batch_write(
                "orgs",
                {"inserts": {source: {"title": updated}}, "sync_level": "full_index"},
            )
            assert started.wait(45), echo_generator.errors
            short = pool.submit(dependencies, 3000)
            long = pool.submit(dependencies, 20000)
            # A separate short poll must observe the stale dependency before
            # changing visibility. Keep the generator blocked until the first
            # in-flight request would have returned a timeout with lineage.
            pending = dependencies(500)
            assert pending.status_code == 409 and source in pending.text, pending.text
            assert not short.done() and not long.done()
            if moved:
                # The credential and its row policy never change. Only the
                # destination row changes while both readers wait for it.
                api.batch_write(
                    "people",
                    {
                        "inserts": {"person": {**subject, "tenant": "other"}},
                        "sync_level": "write",
                    },
                )
                rejected = dependencies(0)
                assert rejected.status_code == 404 and source not in rejected.text
            elif withdraw_key:
                ingress.delete(f"{keys}/{token['key_id']}")
                rejected = dependencies(0)
                assert rejected.status_code == 401 and source not in rejected.text
            else:
                removed = ingress.request_raw(
                    "DELETE", permissions + "?resource=orgs&resourceType=table"
                )
                assert removed.status_code == 204, removed.text
                assert dependencies(0).status_code == 403
                ingress.post(
                    permissions,
                    {"resource": "orgs", "resource_type": "table", "type": "read"},
                )
            assert dependencies(0, owner=True).status_code == 409
            denied = short.result(timeout=10)
            expected = 404 if moved else 403
            assert denied.status_code == expected and source not in denied.text, (
                denied.text
            )
            assert not long.done()
        finally:
            resume.set()
        denied = long.result(timeout=25)
        assert denied.status_code == expected and source not in denied.text, denied.text
    fresh = dependencies(5000, owner=True)
    assert fresh.status_code == 200 and source in fresh.text, fresh.text
    if moved:
        rejected = dependencies(0)
        assert rejected.status_code == 404 and source not in rejected.text
        _check_lineage_manifests(ingress, moved=True, statement=updated)
    assert not echo_generator.errors


@pytest.mark.e2e_resource("antfly_process")
def test_restore_binds_ordered_artifact_source(
    auth_api,  # noqa: F811 - imported pytest fixture
    tmp_path,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    _exercise_restore_binding(
        auth_api, echo_generator, tmp_path, "portable", False, ordered=True
    )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("skip_source", [False, True], ids=["complete", "skipped"])
@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_restore_binds_artifact_source(
    backup_format,
    auth_api,  # noqa: F811 - imported pytest fixture
    tmp_path,
    skip_source,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    _exercise_restore_binding(
        auth_api, echo_generator, tmp_path, backup_format, skip_source
    )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("skip_source", [False, True], ids=["complete", "skipped"])
@pytest.mark.parametrize("backup_format", ["portable", "native"])
@pytest.mark.parametrize("shards", [1, NUM_SHARDS], ids=["single", "multi"])
def test_replicated_restore_binds_artifact_source(
    shards,
    backup_format,
    skip_source,
    echo_generator,  # noqa: F811 - imported pytest fixture
):
    from test_backup_restore import ThreeByThreeBackupCluster

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or Path(binary).name != "antfly":
        pytest.skip("requires the packaged antfly CLI")
    cluster = ThreeByThreeBackupCluster(
        binary,
        auth_enabled=True,
        protect_primary=True,
        protect_raft_transfer=True,
        protect_raft_wal=True,
    )
    try:
        repository = cluster.root / "artifact-backup"
        repository.mkdir()
        api = AuthApi(cluster.data_api_urls[0], cluster)
        _exercise_restore_binding(
            api, echo_generator, repository, backup_format, skip_source, cluster, shards
        )
    finally:
        cluster.stop()


def _exercise_restore_binding(
    api,
    generator,
    repository,
    backup_format,
    skip_source,
    cluster=None,
    shards=1,
    *,
    ordered=False,
):
    from conftest import (
        E2E_BACKUP_CONNECTION,
        _wait_for_restore_job,
        ready_index_status,
    )

    def wait_for_index(table, index):
        status_path = f"/tables/{table}/indexes/{index}"

        def complete():
            response = api.request_raw("GET", status_path, timeout=10)
            if response.status_code == 503:
                return None
            response.raise_for_status()
            return ready_index_status(
                response.json(), until="complete", require_query_fresh=True
            )

        if not _wait_until(complete, timeout=90, interval=0.5):
            info = api.get(status_path)
            pytest.fail(
                f"{status_path} publication did not complete: {json.dumps(info, sort_keys=True)}"
            )

    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    source, output = "restore_source", "restore_output"
    for table in (source, output):
        if cluster is None:
            api.create_table(table, {"num_shards": shards})
        else:
            from test_backup_restore import _create_full_roster_table

            _create_full_roster_table(cluster, api.s, table, {"num_shards": shards})
            assert _wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=shards),
                timeout=90,
            ), cluster.debug_logs()
            # Finish the initial catalog backfill before changing the producer
            # and index definitions that share its publication barrier.
            wait_for_index(table, "full_text_index_v0")
    original = api.get(f"/tables/{source}")["table_id"]
    related_query = {
        "table": source,
        "filter_query": {"field": "org", "term": {"$source": "/org"}},
    }
    if ordered:
        related_query["order_by"] = {"field": "title", "order": "desc"}
    api.put(
        f"/tables/{output}/artifacts/brief/enrichment",
        _enrichment(
            generator,
            {
                "related": {
                    "query": related_query,
                    "fields": ["title"],
                    "max_documents": 10,
                }
            },
        ),
    )
    # Rotate the source ranges so each output depends on another shard.
    prefixes = ("0", "8", "z") if shards == NUM_SHARDS else ("0",)
    sources = {}
    outputs = {}
    expected = {}
    for index, prefix in enumerate(prefixes):
        source_key = f"{prefixes[(index + 1) % shards]}:item"
        output_key = f"{prefix}:out"
        marker = f"Archived private source {prefix}"
        sources[source_key] = {"org": prefix, "title": marker}
        outputs[output_key] = {"org": prefix, "body": "public"}
        expected[
            f"/tables/{output}/documents/{quote(output_key, safe='')}?fields=body,_artifacts"
        ] = marker

    def seed(table, rows, sync_level):
        if cluster is None:
            api.batch_write(table, {"inserts": rows, "sync_level": sync_level})
        else:
            from test_backup_restore import _seed_cluster_docs_when_writable

            # A cross-shard commit can lose the response during enrichment.
            # Reconcile every row before proceeding, without replaying it.
            _seed_cluster_docs_when_writable(
                cluster, api.s, table, rows, sync_level=sync_level, timeout_s=60
            )

    seed(source, sources, "full_text")
    create_index_with_retry(
        api,
        output,
        "brief_search",
        {"type": "full_text", "sources": [{"artifact": "brief", "field": "statement"}]},
    )
    if cluster is not None:
        # Let the new producer and its consumer finish initial publication
        # before the cross-shard transaction advances their input revisions.
        wait_for_index(output, "brief_search")
        wait_for_index(output, "full_text_index_v0")
    seed(output, outputs, "full_index" if cluster else "enrichments")
    query = {
        "full_text_index": "brief_search",
        "full_text_search": {"field": "statement", "match": "archived"},
        "count": True,
        "limit": 0,
    }

    def read_projection(gateway, path):
        response = gateway.request_raw("GET", path, timeout=10)
        # The restore can finish before a newly mounted reader is available.
        # Retry only the explicit transient status within the caller's deadline.
        if response.status_code == 503:
            body = response.json()
            assert body.get("code") == "storage_read_temporarily_unavailable", body
            assert body.get("retryable") is True, body
            assert "Archived private source" not in response.text
            return None
        assert response.status_code == 200, response.text
        return response.json()

    def check_denied(api):
        response = api.request_raw(
            "POST", f"/tables/{output}/query", json=query, timeout=10
        )
        if response.status_code == 503:
            return False
        assert response.status_code == 403, response.text
        assert "Archived private source" not in response.text
        for path in expected:
            visible = read_projection(api, path)
            if visible is None:
                return False
            assert visible["body"] == "public", visible
            assert "brief" not in visible.get("_artifacts", {}), visible
        return True

    def indexed(api, request):
        response = api.request_raw(
            "POST", f"/tables/{output}/query", json=request, timeout=10
        )
        if response.status_code == 503:
            return False
        assert response.status_code == 200, response.text
        return response.json()["responses"][0]["hits"]["total"]["value"] == shards

    gateways = [api]
    if cluster is not None:
        for url in cluster.data_api_urls[1:]:
            gateway = AuthApi(url, cluster)
            _as(gateway, "admin", AUTH_BOOTSTRAP_PASSWORD)
            gateways.append(gateway)

    public_query = {
        **query,
        "full_text_index": "full_text_index_v0",
        "full_text_search": {"field": "body", "match": "public"},
    }

    def check_visible(gateway):
        assert _wait_until(lambda: indexed(gateway, query)), gateway.url
        assert _wait_until(lambda: indexed(gateway, public_query)), gateway.url
        for path, marker in expected.items():

            def projected():
                document = read_projection(gateway, path)
                if document is None:
                    return False
                brief = document.get("_artifacts", {}).get("brief")
                if not brief:
                    return False
                assert marker in str(brief), brief
                assert all(
                    other not in str(brief)
                    for other in expected.values()
                    if other != marker
                ), brief
                return True

            assert _wait_until(projected), (gateway.url, gateway.get(path))

    for gateway in gateways:
        check_visible(gateway)
    if cluster is not None:
        # Sealing the cluster backup requires quiescent index repair state.
        wait_for_index(source, "full_text_index_v0")
        wait_for_index(output, "full_text_index_v0")
        wait_for_index(output, "brief_search")
    archive = {
        "backup_id": "artifact-restore",
        "connection": E2E_BACKUP_CONNECTION,
        "location": repository.resolve().as_uri(),
    }
    coordinator = (
        api
        if cluster is None
        else AuthApi(cluster.metadata_leader_public_url(), cluster)
    )
    backup = coordinator.post("/backup", {**archive, "format": backup_format})
    assert backup["status"] == "completed", backup
    assert {t["name"] for t in backup["tables"]} == {source, output}
    if cluster is not None:
        from test_backup_restore import _backup_entry_public_name

        aggregate = json.loads(
            (repository / "artifact-restore-cluster-metadata.json").read_bytes()
        )
        for entry in aggregate["tables"]:
            docs = {source: sources, output: outputs}[_backup_entry_public_name(entry)]
            manifest = json.loads(
                (repository / f"{entry['table_backup_id']}-metadata.json").read_bytes()
            )
            assert len(manifest["shards"]) == shards
            groups = set()
            for key in docs:
                (owner,) = [
                    shard
                    for shard in manifest["shards"]
                    if shard["start_key"] <= key
                    and (shard.get("end_key") is None or key < shard["end_key"])
                ]
                groups.add(owner["group_id"])
            assert len(groups) == shards
    for table in [output] if skip_source else [output, source]:
        api.delete(f"/tables/{table}")
        assert _wait_until(
            lambda: (
                api.request_raw("GET", f"/tables/{table}", timeout=5).status_code == 404
            )
        )
    accepted = coordinator.post(
        "/restore", {**archive, "restore_mode": "skip_if_exists"}
    )

    def restore_diagnostics():
        if cluster is None:
            return api._server.debug_logs()
        from conftest import _read_log_tail
        from test_backup_restore import _restore_wait_diagnostics

        observations = _restore_wait_diagnostics(
            coordinator.s, cluster, accepted["job_id"]
        )
        # Keep the coordinator and owner observations together even when the
        # generic timeout helper truncates the start of a large cluster log.
        progress = []
        for log in [*cluster.metadata_log_paths, *cluster.data_log_paths]:
            lines = [
                line
                for line in _read_log_tail(log, limit=65536).splitlines()
                if "restore work slice" in line
                or "restore staging retry" in line
                or "index repair pass" in line
            ]
            progress.append((log.name, lines[-3:]))
        return f"restore progress={progress!r} metadata={observations!r}"

    restored = _wait_for_restore_job(
        coordinator.get, accepted, debug_logs=restore_diagnostics
    )
    assert restored["committed_table_count"] == 2 - int(skip_source), restored
    assert restored["skipped_table_count"] == int(skip_source), restored
    current = api.get(f"/tables/{source}")["table_id"]
    assert (current == original) == skip_source

    def check_binding(gateway):
        if skip_source:
            # Even the administrator cannot resolve the skipped source by name.
            assert _wait_until(lambda: check_denied(gateway))
            assert _wait_until(lambda: indexed(gateway, public_query)), gateway.url
        else:
            check_visible(gateway)

    if cluster is None:
        check_binding(api)
        api._server.restart()
    else:
        for table in (source, output):
            cluster.table_ids[table] = int(api.get(f"/tables/{table}")["table_id"])
            assert _wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=shards),
                timeout=90,
            ), cluster.debug_logs()
    for gateway in gateways:
        check_binding(gateway)

    # HTTP users and permissions are local to each data process. Exercise
    # the same revocation independently on every gateway.
    reader = "archive_reader"
    for gateway in gateways:
        _create_user(gateway, reader, [(output, "read"), (source, "read")])
        _as(gateway, reader, reader)
        check_binding(gateway)
        _as(gateway, "admin", AUTH_BOOTSTRAP_PASSWORD)
        revoked = gateway.request_raw(
            "DELETE",
            f"/auth/v1/users/{reader}/permissions?resource={source}&resourceType=table",
            timeout=10,
        )
        assert revoked.status_code == 204, revoked.text
        _as(gateway, reader, reader)
        assert _wait_until(lambda: check_denied(gateway))
        assert _wait_until(lambda: indexed(gateway, public_query)), gateway.url


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-quepaxa"], indirect=True
)
def test_vector_backfill_with_unrelated_rows(
    derived_artifact_auth_api, progressive_openai_embedder
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    # Each range starts with a live title-only row. Only the authored body
    # should produce a vector, even on a shard with no eligible inputs.
    api.create_table("historical", {"num_shards": NUM_SHARDS})
    api.batch_write(
        "historical",
        {"inserts": {"eligible": {"body": "indexed passage"}}, "sync_level": "write"},
    )
    api.markers.add(b"indexed passage")
    api.put(
        "/tables/historical/artifacts/dense/enrichment",
        {
            "kind": "embedding",
            "expected_dims": 3,
            "field": "body",
            "producer": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": progressive_openai_embedder.url,
            },
        },
    )
    create_index_with_retry(
        api,
        "historical",
        "semantic",
        {
            "type": "embeddings",
            # Title-only documents are intentional. Strict coverage would
            # count their skipped outcomes as degraded even after replay.
            "coverage_policy": "partial",
            "sources": [{"artifact": "dense"}],
        },
    )
    query = {
        "embeddings": {"semantic": [1.0, 0.0, 0.0]},
        "indexes": ["semantic"],
        "limit": 10,
    }

    def projected():
        response = api.request_raw("POST", "/tables/historical/query", json=query)
        if response.status_code == 503:
            return False
        response.raise_for_status()
        hits = response.json()["responses"][0]["hits"]["hits"]
        if not hits:
            return False
        assert [hit["_id"] for hit in hits] == ["eligible"]
        index = api.request_raw("GET", "/tables/historical/indexes/semantic")
        if index.status_code == 503:
            return False
        index.raise_for_status()
        coverage = index.json()["status"]["coverage"]
        if not coverage["healthy"]:
            return False
        assert coverage["source_total"] == NUM_SHARDS + 1
        assert coverage["produced"] == 1
        assert coverage["skipped"] == NUM_SHARDS
        assert coverage["terminal_failed"] == 0
        return True

    for cold in (False, True):
        if cold:
            api.restart()
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        assert _wait_until(projected, timeout=60, interval=0.5), _projection_status(
            api, "historical", "semantic"
        )


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-quepaxa"], indirect=True
)
def test_generated_chunk_replay_after_skipped_backfill(
    derived_artifact_auth_api,
    echo_generator,  # noqa: F811 - imported pytest fixture
    progressive_openai_embedder,
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("history", {"num_shards": NUM_SHARDS})
    # Each range has a live title-only row. No producer can create a
    # vector until an eligible body arrives after the cold restart.
    artifacts = "/tables/history/artifacts"
    api.create_table("upstream", {"num_shards": 1})
    api.batch_write("upstream", {"inserts": {"ref": {"title": "private context"}}})
    api.put(
        f"{artifacts}/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "source": {
                    "document": {"table": "upstream", "key_from": "/source"},
                    "fields": ["title"],
                }
            },
        ),
    )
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
            "expected_dims": 3,
            "field": "text",
            "source_artifact_name": "chunks",
            "producer": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": progressive_openai_embedder.url,
            },
        },
    )
    path = "/tables/history/indexes/semantic"
    api.post(
        path,
        {
            "type": "embeddings",
            "coverage_policy": "partial",
            "sources": [{"artifact": "dense"}],
        },
    )

    observed = {}

    def caught_up(produced):
        response = api.request_raw("GET", path)
        observed["http_status"] = response.status_code
        if response.status_code == 503:
            return False
        response.raise_for_status()
        status = response.json()["status"]
        coverage = status.get("coverage") or {}
        publication = status.get("publication") or {}
        observed["publication"] = {
            key: publication[key]
            for key in ("complete", "target_vectors", "searchable_vectors")
            if type(publication.get(key)) in (int, bool)
        }
        for key in (
            "source_total",
            "produced",
            "skipped",
            "terminal_failed",
            "healthy",
        ):
            observed[key] = coverage.get(key)
        for key in (
            "total_indexed",
            "replay_applied_sequence",
            "replay_target_sequence",
        ):
            observed[key] = status.get(key)
        return (
            coverage.get("healthy")
            and coverage["source_total"] == NUM_SHARDS + produced
            and coverage["skipped"] == NUM_SHARDS
            and coverage["produced"] == produced
            and coverage["terminal_failed"] == 0
            and status["replay_applied_sequence"] == status["replay_target_sequence"]
            # Coverage counts source documents. A generated statement can
            # produce multiple independently searchable chunk vectors.
            and publication.get("complete")
            and publication["target_vectors"] == publication["searchable_vectors"]
            and publication["searchable_vectors"] == status["total_indexed"]
            and (status["total_indexed"] > 0) == bool(produced)
        )

    def replay_failure(phase):
        return {
            "phase": phase,
            "last_observation": observed,
            "projection": _projection_status(api, "history", "semantic"),
        }

    for cold in (False, True):
        if cold:
            api.restart()
            _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
        assert _wait_until(lambda: caught_up(0), timeout=60), replay_failure(
            "restart" if cold else "initial backfill"
        )
    body = secrets.token_hex(16)
    api.markers.add(body.encode())
    api.batch_write(
        "history",
        {
            "inserts": {"eligible": {"body": body, "source": "ref"}},
            "sync_level": "write",
        },
    )
    assert _wait_until(lambda: caught_up(1), timeout=60), replay_failure(
        "eligible write"
    )

    result = api.post(
        "/tables/history/query",
        {
            "embeddings": {"semantic": [1.0, 0.0, 0.0]},
            "indexes": ["semantic"],
            "limit": 10,
        },
    )
    hits = result["responses"][0]["hits"]["hits"]
    identity = _artifact_identity("eligible", "chunks")
    expected = {f"af1:chunk:{identity}:{i}" for i in range(observed["total_indexed"])}
    assert {hit["_id"] for hit in hits} == expected
