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

"""Exercise table-scoped HA recovery on a restored, encrypted-volume primary."""

import json
import subprocess
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
import test_backup_restore as storage
import test_replication_conformance as replication
import test_standby as ha
from recovery_files import file_sha256
from retained_root import audit_standby_metadata_retirement

_OWNER = "antfly/standalone/metadata/v1"
_ROTATION = storage.envelope_rotation


def _seed(cluster, workload, ring, evidence):
    """Install the complete snapshot, including all pre-existing table rows."""
    primary = cluster.primary
    generation = f"restored-{workload.mode}"
    binding = {
        "topology_id": "qualification",
        "topology_generation": 1,
        "node_id": cluster.standby.node_id,
        "target_pvc_name": "standby-data",
        "target_pvc_uid": "standby-data-incarnation-1",
    }
    capture = primary.admin_post(
        "/base-backups/capture",
        {"slot_name": cluster.standby.slot_name, "generation": generation, **binding},
        timeout_s=60,
        request_timeout_s=60,
    )
    complete = Path(capture["generation_root"]) / "COMPLETE.json"
    assert file_sha256(complete).hex() == capture["capture_receipt_sha256"]
    checkpoint = json.loads(complete.read_bytes())
    assert all(checkpoint[k] == v for k, v in cluster.seed_identity().items())
    content = Path(capture["content_root"])
    retained = ha._audit_metadata_seed(
        primary.binary, cluster.root, content, generation, ring
    )
    seed = content / "standalone-metadata.afe"
    digest, size = file_sha256(seed).hex(), seed.stat().st_size
    lsn = ha._start_captured_standby(cluster, capture, generation, binding)
    assert lsn == checkpoint["checkpoint_lsn"] == checkpoint["backup_lsn"] > 0
    _standby_rows(cluster, workload)
    evidence.record(
        "seed", generation=generation, checkpoint_lsn=lsn, rows=len(workload.rows)
    )
    evidence.record(
        "checkpoints", generation=generation, sha256=digest, size_bytes=size
    )
    return capture, generation, binding, retained, digest


def _standby_rows(cluster, workload, *, include_later=False):
    keys = [*workload.rows]
    if include_later:
        keys.append("later")
    actual = {
        key: ha._wait_for_standby_lookup(cluster, workload.table, key) for key in keys
    }
    workload.assert_rows(actual, include_later=include_later)


def _enrollment(cluster, ring, evidence):
    stores = [
        (node.node_root / "metadata/local-state/metadata-apply-store").resolve(
            strict=True
        )
        for node in (cluster.primary, cluster.standby)
    ]
    storage._assert_archive_device(cluster.root.parent, *stores)
    enrolled = {}
    for store in stores:
        row = _ROTATION.verify(
            cluster.primary.binary, store, _OWNER, ring, ("metadata",)
        )
        assert row["index_format"] == "primary"
        assert row["required_wal_cipher"] == "aes256-gcm"
        assert row["sha256"] == file_sha256(store / "directory.key").hex()
        enrolled[store] = row
    assert len({row["store_id"] for row in enrolled.values()}) == 2
    evidence.record("enrollment", stores=len(enrolled), **cluster.seed_identity())
    return enrolled


def _rotate(node, store, before, ring, key_id, successor, other):
    """Rewrap only this stopped role. The other role keeps serving."""
    node.stop()
    _ROTATION.rewrap(node.binary, store, _OWNER, ring, successor)
    _ROTATION.verified_successor(
        node.binary,
        store,
        _OWNER,
        ring,
        successor,
        {"id": "metadata"},
        {"id": key_id},
        before,
    )
    denied = subprocess.run(
        _ROTATION.verification_command(node.binary, store, _OWNER, other),
        capture_output=True,
        timeout=30,
    )
    assert denied.returncode == 1
    _ROTATION.verify_denial_diagnostic(
        denied.stdout, denied.stderr, "storage", "Unavailable"
    )
    node.metadata_keyring = successor
    node.start()


@dataclass(frozen=True)
class _Acknowledged:
    key: str
    batch: dict
    lsn: int
    committed: tuple
    receipt: dict


def _replay(backend, workload, monkeypatch, evidence):
    key = "standby-recovery"
    batch = {"sync_level": "write", "inserts": {"later": workload.later}}
    lsn, committed, response = replication._recover_pending_standby_batch(
        backend, monkeypatch, key, batch, "later", workload.later
    )
    assert response.status_code == 201, response.text
    receipt = response.json()
    assert receipt == {
        "status": "committed",
        "inserted": 1,
        "deleted": 0,
        "transformed": 0,
    }
    _standby_rows(backend.owner, workload, include_later=True)
    evidence.record(
        "acknowledgement",
        lsn=lsn,
        sync_mode="remote_apply",
        changed_policy_rejected=True,
    )
    evidence.record("replay", lsn=lsn, rows=len(workload.rows) + 1)
    return _Acknowledged(key, batch, lsn, committed, receipt)


def _promote(backend, workload, acknowledged, primary_ring, monkeypatch, evidence):
    cluster = backend.owner
    key, batch, lsn = acknowledged.key, acknowledged.batch, acknowledged.lsn
    committed, receipt = acknowledged.committed, acknowledged.receipt

    def check():
        rows = {row: backend.lookup(row, mounting=True)[0] for row in workload.rows}
        later = backend.lookup("later")
        assert later == committed
        workload.assert_rows({**rows, "later": later[0]}, include_later=True)
        replay = backend.batch(batch, key=key)
        assert replay.status_code == 201, replay.text
        assert replay.json() == receipt
        assert backend.lookup("later") == committed

    # Recover the acknowledged receipt on the rewrapped original primary first.
    check()
    assert ha._primary_lsn(cluster) == lsn
    backend.restart()
    check()
    fence = cluster.standby.admin_get("/fence/current")["receipt"]
    assert fence["required_lsn"] == fence["observed_lsn"] == lsn
    evidence.record(
        "promotion",
        switch_lsn=lsn + 1,
        timeline_id=fence["new_timeline_id"],
        epoch=fence["new_epoch"],
    )
    replication._restart_promoted_receipt(
        backend,
        monkeypatch,
        lsn,
        key,
        batch,
        receipt,
        primary_ring=primary_ring,
    )
    check()
    from standby_migration import _assert_index

    promoted = replace(workload, rows=workload.rows | {"later": workload.later})
    index = _assert_index(cluster.standby, promoted, hot_standby=True)
    assert index == evidence.observations["indexes"]["index_name"]
    assert cluster.standby.admin_get("/fence/current")["receipt"] == fence
    durable = cluster.standby.admin_get("/primary/status")["snapshot"]["current_lsn"]
    assert durable == lsn + 1
    evidence.record(
        "fencing",
        primary_id=cluster.primary.node_id,
        fence_sha256=ha._canonical_json_sha256(fence),
    )
    evidence.record(
        "restart",
        durable_lsn=durable,
        rows=len(promoted.rows),
        indexed_rows=len(promoted.rows),
    )


def _retained(cluster, seed, stores, ring, successors, evidence):
    """Both live KEKs changed. Immutable archives must still prevent retirement."""
    capture, generation, binding, retained, digest = seed
    # Fetch the published object again with both servers offline. The original
    # staging directory and activated copy cannot satisfy this restore.
    with TemporaryDirectory(dir=cluster.root) as work:
        stage = Path(work) / "restored"
        cluster.seed_artifact(
            "restore",
            capture,
            generation,
            cluster.standby.slot_name,
            binding,
            location=(cluster.root / "object-store").as_uri(),
            staging_root=stage,
            **cluster.seed_identity(),
        )
        saved = retained / "generations" / generation / "content"
        assert file_sha256(stage / "standalone-metadata.afe").hex() == digest
        assert file_sha256(stage / "TOPOLOGY.json") == file_sha256(
            saved / "TOPOLOGY.json"
        )
    refs = audit_standby_metadata_retirement(
        cluster.primary.binary, cluster.root, retained, stores, ring, successors
    )
    assert len(refs["metadata"]) == 2
    evidence.record(
        "archives", generation=generation, sha256=digest, copies=len(refs["metadata"])
    )
    evidence.record(
        "retained", dependencies=sum(map(len, refs.values())), key_reference="metadata"
    )
    evidence.record(
        "retirement",
        status="retirement_dependency",
        live_stores_rewrapped=len(stores),
        retained_seeds=len(refs["metadata"]),
        omitted_seeds_rejected=True,
    )


def qualify_standby(cluster, ring, monkeypatch, workload, evidence):
    """Qualify an already restored single-table primary on its original backend."""
    primary, standby = cluster.primary, cluster.standby
    assert primary.shard_id and primary.table_id
    assert standby.shard_id == primary.shard_id and standby.table_id == primary.table_id
    seed = _seed(cluster, workload, ring, evidence)
    enrolled = _enrollment(cluster, ring, evidence)
    source, installed = enrolled
    first = ha._auth_ring(cluster.root, "metadata-primary")
    second = ha._auth_ring(cluster.root, "metadata-standby")
    successors = {
        source: ("metadata-primary", first),
        installed: ("metadata-standby", second),
    }
    # Replay on the rewrapped standby, then rotate the primary. Keep the
    # original receipt and row version through both cold restarts.
    lsn = ha._primary_lsn(cluster)
    _rotate(
        standby, installed, enrolled[installed], ring, *successors[installed], first
    )
    ha._wait_for_standby_applied(cluster, lsn, require_live_replication=True)
    _standby_rows(cluster, workload)
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        url = primary.url + ha.DB_API_ROOT
        group = replication._public_group(session, url, workload.table)
        assert group == primary.shard_id
        backend = replication.ReplicationBackend(
            "hot_standby", cluster, session, url, workload.table, group
        )
        acknowledged = _replay(backend, workload, monkeypatch, evidence)
        _rotate(primary, source, enrolled[source], ring, *successors[source], second)
        ha._wait_for_primary_slot_applied(cluster, standby.slot_name, acknowledged.lsn)
        _standby_rows(cluster, workload, include_later=True)
        evidence.record(
            "independent_keys",
            primary_scope_id=enrolled[source]["store_id"],
            standby_scope_id=enrolled[installed]["store_id"],
            wrong_keys_rejected=True,
        )
        evidence.record(
            "rotation",
            stores=len(enrolled),
            predecessor="metadata",
            primary_successor="metadata-primary",
            standby_successor="metadata-standby",
        )
        _promote(backend, workload, acknowledged, first, monkeypatch, evidence)
    standby.stop()
    journals = [
        primary.ha_root / "primary.wal",
        standby.ha_root / "log.wal",
        standby.ha_root / "progress.wal",
        primary.ha_root / "fence.wal",
        standby.ha_root / "fence.wal",
    ]
    storage._assert_archive_device(
        cluster.root.parent, *journals, primary.ha_root / "slots"
    )
    members = []
    for root in journals:
        files = [root] if root.is_file() else root.rglob("*")
        durable = [p for p in files if p.is_file() and p.stat().st_size]
        assert durable, root
        members.extend(durable)
    storage._assert_archive_device(cluster.root.parent, *members)
    evidence.record("journals", files=len(members), encrypted_volume=True)
    _retained(cluster, seed, list(enrolled), ring, successors, evidence)
