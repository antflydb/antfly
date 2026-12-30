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

"""Migrate an unkeyed standalone store before attaching hot standby.

The native table, indexes, restore repository and HA journal live on the
encrypted test volume. The catalog, workflow stores and portable archive
each have their own wrapping key.
"""

from __future__ import annotations

import json
import os
import secrets
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
import requests

import conftest as harness
import test_standby as ha
from encryption_qualification import Evidence, Workload
from helpers import wait_until
from recovery_files import assert_no_cleartext, contains_marker, file_sha256
from replication_recovery_workload import RECOVERY_INDEX, create_recovery_index
from test_encrypted_volume_recovery import keyring, recovery_cli

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from recovery import envelope_rotation
    from recovery.evidence import data_root_id
    from recovery.replica_directories import transaction_sessions, workflow_owner

_METADATA = "ANTFLY_STANDALONE_METADATA_KEYRING"
_WORKFLOW = "ANTFLY_STANDALONE_WORKFLOW_KEYRING"
_OWNER = "antfly/standalone/metadata/v1"


def _metadata(node):
    return (node.node_root / "metadata/local-state/metadata-apply-store").resolve(
        strict=True
    )


def _audit_stopped(node, workload):
    # Current restores live in the catalog lifecycle journal. Verify the
    # independent API workflow store too so a migration cannot leave its
    # legacy job inbox exposed on the recipient.
    replica = node.node_root / "replicas"
    identity = data_root_id((replica / "root_identity.checkpoint").read_bytes())
    sessions = transaction_sessions(identity.hex())
    owners = {
        _METADATA: (_metadata(node), _OWNER, "metadata"),
        _WORKFLOW: (
            replica / "api-restore-jobs",
            workflow_owner(sessions.owner, "restore"),
            "workflow",
        ),
    }
    receipts = {}
    for setting, (root, owner, role) in owners.items():
        receipt = envelope_rotation.verify(
            node.binary, root, owner, Path(os.environ[setting]), (role,)
        )
        assert receipt["required_wal_cipher"] == "aes256-gcm"
        assert receipt["sha256"] == file_sha256(root / "directory.key").hex()
        assert_no_cleartext(
            root,
            [
                b"metadata_incarnation",
                workload.table.encode(),
                b"cancel-standby-migration",
                b"resume-standby-migration",
            ],
        )
        receipts[role] = receipt
    assert receipts["metadata"]["store_id"] != receipts["workflow"]["store_id"]
    return receipts


def _table_url(node, workload):
    return f"{node.url}{ha.DB_API_ROOT}/tables/{workload.table}"


def _assert_rows(node, workload):
    workload.assert_rows(
        {key: node.lookup_key(workload.table, key) for key in workload.rows}
    )


def _assert_index(node, workload, *, hot_standby=False):
    """Require actual index lookups, including after a cold open without the archive."""
    url = _table_url(node, workload)
    relational = workload.mode == "relational"
    if relational:
        schema = node._check(requests.get(url, timeout=5))["schema"]["version"]
        if hot_standby:
            # The adjacent typed mutation route is outside RemoteApply. A
            # published duplicate would also change the indexed result below.
            probe = "unreplicated"
            rejected = requests.post(
                f"{url}/rows/mutate",
                json={
                    "schema_version": schema,
                    "sync_level": "write",
                    "mutations": [
                        {
                            "key": probe,
                            "expected_version": "0",
                            "row": next(iter(workload.rows.values())),
                        }
                    ],
                },
                timeout=5,
            )
            assert rejected.status_code == 503
            assert rejected.json()["code"] == "ha_mutation_not_replicated"
            path = harness.lookup_key_path(workload.table, probe)
            assert (
                requests.get(node.url + ha.DB_API_ROOT + path, timeout=5).status_code
                == 404
            )

    last = {}

    def check():
        for key, row in workload.rows.items():
            body = row["body"]
            if relational:
                payload = {
                    "schema_version": schema,
                    "index": "by_body",
                    "fields": ["body"],
                    "lower": {"values": [body]},
                    "upper": {"values": [body]},
                    "limit": 2,
                }
                path = "rows/query"
            else:
                payload = {
                    "full_text_index": RECOVERY_INDEX,
                    "full_text_search": {"match": {"field": "body", "text": body}},
                    "limit": 2,
                }
                path = "query"
            response = requests.post(f"{url}/{path}", json=payload, timeout=5)
            if response.status_code in (409, 503):
                last["status"] = response.status_code
                if response.text.isidentifier() and len(response.text) < 80:
                    last["error"] = response.text
                elif response.headers.get("content-type", "").startswith(
                    "application/json"
                ):
                    code = response.json().get("code")
                    assert code != "ha_mutation_not_replicated", code
                    if isinstance(code, str) and code.isidentifier():
                        last["error"] = code
                return False
            response.raise_for_status()
            if relational:
                items = [json.loads(line) for line in response.text.splitlines()]
                if [(item["_id"], item["row"]) for item in items] != [(key, row)]:
                    last.update(
                        count=len(items),
                        key_match=any(item["_id"] == key for item in items),
                        body_match=any(item["row"] == row for item in items),
                    )
                    return False
            else:
                found = [
                    hit["_id"]
                    for result in response.json()["responses"]
                    if RECOVERY_INDEX in result.get("resolved_indexes", ())
                    for hit in result.get("hits", {}).get("hits", ())
                ]
                if found != [key]:
                    return False
        return True

    assert wait_until(check, timeout_s=60, interval_s=0.25), last
    return "by_body" if relational else RECOVERY_INDEX


def _export(work, binary, cli, workload, evidence, archive, key):
    source = ha.HACluster(binary, workspace=work)
    try:
        node = source.primary
        node.start(standalone_setup=True)
        definition = workload.definition(shards=1)
        # HA cannot reopen a table with the local-only vector store.
        node.create_table(
            workload.table,
            schema=definition.get("schema"),
            storage={"dense_embeddings": "primary_lsm"},
        )
        if workload.mode == "document":
            with requests.Session() as session:
                create_recovery_index(
                    session, node.url + ha.DB_API_ROOT, workload.table
                )
        # A single standalone process owns admission and publication. Give
        # the restore worker real indexed work and require a live attempt
        # before taking either fault. Remove the extra keys before HA capture.
        probes = []
        for offset in range(0, 4096, 256):
            batch = {
                f"probe:{i}": {"body": secrets.token_hex(96)}
                for i in range(offset, offset + 256)
            }
            node.batch_write(workload.table, batch)
            probes.extend(batch)
        node.batch_write(workload.table, workload.rows)
        _assert_rows(node, workload)
        _assert_index(node, workload)
        repo = source.root / "export"
        repo.mkdir()
        cli(
            work,
            "backup",
            "--table",
            workload.table,
            "--backup-id",
            "standby-input",
            "--connection",
            harness.E2E_BACKUP_CONNECTION,
            "--location",
            repo.as_uri(),
            "--url",
            node.url,
            "--format",
            "portable",
            "--out",
            archive,
            "--keyring",
            key,
            "--cipher",
            "aes256-gcm",
        )
        node.stop()
        markers = [row["body"].encode() for row in workload.rows.values()]
        (table,) = (node.node_root / "replicas").glob("group-*/table-db")
        assert not (table / "directory.key").exists()
        assert not (_metadata(node) / "directory.key").exists()
        assert any(
            contains_marker(path, markers)
            for path in table.rglob("*")
            if path.is_file()
        )
        evidence.record(
            "plaintext", rows=len(markers), raw_marker=True, metadata_unenrolled=True
        )
    finally:
        source.close()
    # Only the authenticated portable file survives the source deployment.
    assert not repo.exists()
    verified = json.loads(
        cli(
            work,
            "--output",
            "json",
            "backup",
            "verify",
            "--input",
            archive,
            "--keyring",
            key,
        ).stdout
    )
    digest = file_sha256(archive).hex()
    assert verified["sha256"] == digest
    assert verified["wrapping_key_id"] == "archive"
    assert verified["cipher"] == "aes256-gcm"
    assert not contains_marker(archive, markers)
    evidence.record(
        "backup",
        sha256=digest,
        cipher=verified["cipher"],
        wrapping_key_id=verified["wrapping_key_id"],
    )
    return digest, probes


def _job(node, admitted, phase):
    def observe():
        response = requests.get(
            f"{node.url}{ha.DB_API_ROOT}/restore/jobs/{admitted['job_id']}", timeout=5
        )
        response.raise_for_status()
        job = response.json()
        for field in ("job_id", "idempotency_key", "table_name", "backup_id"):
            assert job[field] == admitted[field], field
        if phase != "succeeded":
            assert job["published_table_count"] == job["completed_table_count"] == 0
        if job["phase"] == phase:
            return job
        assert job["phase"] in ("queued", "running"), (job["phase"], job.get("error"))

    observed = wait_until(
        observe, timeout_s=90, interval_s=0.005 if phase == "running" else 0.1
    )
    assert observed, f"restore did not enter {phase}"
    return observed


def _restore(node, root, cli, workload, evidence, archive, key, digest, probes):
    def submit(request_key, ring, *, check=True):
        repo = root / request_key
        return cli(
            root,
            "--output",
            "json",
            "restore",
            "--input",
            archive,
            "--keyring",
            ring,
            "--source-sha256",
            digest,
            "--table",
            workload.table,
            "--connection",
            harness.E2E_BACKUP_CONNECTION,
            "--location",
            repo.as_uri(),
            "--url",
            node.url,
            "--idempotency-key",
            request_key,
            check=check,
        )

    def running(request_key):
        admitted = json.loads(submit(request_key, key).stdout)
        assert admitted["idempotency_key"] == request_key
        assert admitted["table_name"] == workload.table
        attempt = _job(node, admitted, "running")
        assert attempt["attempt_id"] > 0
        return attempt

    wrong = keyring(root / "wrong.json", "archive")
    assert submit("wrong-key", wrong, check=False).returncode > 0
    assert not (root / "wrong-key").exists()
    assert requests.get(_table_url(node, workload), timeout=5).status_code == 404

    first = running("cancel-standby-migration")
    cancellation = requests.delete(
        f"{node.url}{ha.DB_API_ROOT}/restore/jobs/{first['job_id']}", timeout=10
    )
    assert cancellation.status_code == 200
    assert cancellation.json()["job_id"] == first["job_id"]
    terminal = _job(node, first, "cancelled")
    assert terminal["cancel_requested"]
    assert requests.get(_table_url(node, workload), timeout=5).status_code == 404
    evidence.record("cancellation", job_id=terminal["job_id"], published_tables=0)

    interrupted = running("resume-standby-migration")
    assert interrupted["job_id"] != first["job_id"]
    node.proc.kill()
    assert node.proc.wait(timeout=10) < 0
    node.stop()
    before = _audit_stopped(node, workload)
    evidence.record(
        "interruption",
        job_id=interrupted["job_id"],
        attempt_id=interrupted["attempt_id"],
    )

    # The fresh process must pick up the original durable attempt. Never
    # re-submit the CLI command or let a second job stand in for recovery.
    node.start(standalone_setup=True)
    assert _job(node, first, "cancelled")["cancel_requested"]
    resumed = _job(node, interrupted, "succeeded")
    assert resumed["attempt_id"] > interrupted["attempt_id"]
    assert not resumed["cancel_requested"]
    assert resumed["published_table_count"] == resumed["completed_table_count"] == 1
    evidence.record(
        "resume", job_id=resumed["job_id"], attempt_id=resumed["attempt_id"]
    )
    _assert_rows(node, workload)
    assert node.lookup_key(workload.table, probes[-1])["body"]
    for offset in range(0, len(probes), 256):
        node._check(
            node.submit_batch_response(
                workload.table,
                {
                    "deletes": probes[offset : offset + 256],
                    "sync_level": "full_index",
                },
            )
        )
    node.stop()
    after = _audit_stopped(node, workload)
    for role, prior in before.items():
        assert after[role]["store_id"] == prior["store_id"]
        assert after[role]["sha256"] == prior["sha256"]
    return after


@contextmanager
def migrated_primary(work, monkeypatch, workload: Workload, evidence: Evidence):
    """Hand off a live, scoped primary only after a cold encrypted recovery."""
    assert work.is_mount()
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    monkeypatch.delenv(_METADATA, raising=False)
    monkeypatch.delenv(_WORKFLOW, raising=False)
    cli = recovery_cli(binary)
    cluster = ha.HACluster(binary, workspace=work)
    try:
        node = cluster.primary
        with TemporaryDirectory(dir=work) as scratch:
            root = Path(scratch).resolve(strict=True)
            archive, key = root / "standby.afe", ha._auth_ring(root, "archive")
            digest, probes = _export(
                work, binary, cli, workload, evidence, archive, key
            )
            ring = ha._auth_ring(cluster.root, "metadata")
            monkeypatch.setenv(_METADATA, str(ring))
            workflow = ha._auth_ring(cluster.root, "workflow")
            monkeypatch.setenv(_WORKFLOW, str(workflow))
            node.start(standalone_setup=True)
            receipts = _restore(
                node, root, cli, workload, evidence, archive, key, digest, probes
            )

        assert not root.exists()
        store = _metadata(node)
        # Discover the real table and shard from a seed, discarding only the
        # inspection slot's HA state before starting table-scoped replication.
        cluster.configure_table_identity(shard_id=0, table_id=0)
        node.start()
        _assert_rows(node, workload)
        for probe in (probes[0], probes[-1]):
            url = (
                node.url
                + ha.DB_API_ROOT
                + harness.lookup_key_path(workload.table, probe)
            )
            assert requests.get(url, timeout=5).status_code == 404
        index = _assert_index(node, workload, hot_standby=True)
        shard, table = ha._table_identity_from_catalog(node, workload.table)
        assert shard > 0 and table > 0
        node.reset_ha_state()
        primary = node.node_root / f"replicas/group-{shard}/table-db"
        assert primary.is_dir() and any((primary / "wal").glob("*.log"))
        assert all(
            path.stat().st_dev == work.stat().st_dev
            for path in (store, ring, workflow, primary)
        )
        cluster.configure_table_identity(shard_id=shard, table_id=table)
        node.start()
        evidence.record(
            "restore",
            rows=len(workload.rows),
            wrong_key_rejected=True,
            encrypted_volume=True,
            metadata_verified=True,
        )
        evidence.record("indexes", index_name=index, rows=len(workload.rows))
        evidence.record(
            "artifacts",
            metadata_key_id=receipts["metadata"]["wrapping_key_id"],
            workflow_key_id=receipts["workflow"]["wrapping_key_id"],
            authenticated=True,
        )
        yield cluster, ring
    finally:
        cluster.close()
