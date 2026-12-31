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

"""Controller-managed portable migration across a live metadata worker change."""

import json
import os
from pathlib import Path

import pytest
import requests

import test_backup_restore as backup
from e2e_scheduler import e2e_resource
from encrypted_volumes import migration_disks, record_volume_evidence
from encryption_qualification import (
    CASES,
    VOTER_TEXT_INDEX,
    Evidence,
    Workload,
    assert_index_rows,
)
from recovery_files import file_sha256
from replica_operation import ReplicaOperation
from replica_takeover import only_publication, take_over
from test_encrypted_volume_recovery import keyring, recovery_cli
from voter_qualification import Migration


def _portable_input(binary, backend, session, work, case, inputs, cli):
    """Export on the same backend and shut down the donor before recovery."""
    source = backup.ThreeByThreeBackupCluster(binary, backend=backend, root_parent=work)
    try:
        assert source.backend == source.data_backend == backend
        backup._create_cluster_table_when_admitted(
            source, session, case.table, case.definition(shards=3)
        )
        topology = backup.wait_until(
            lambda: source.fully_replicated_topology(case.table, shard_count=3),
            timeout_s=90,
        )
        assert topology
        backup._seed_cluster_docs_when_writable(source, session, case.table, case.rows)
        backup._assert_group_local_rows(source, topology, case.rows)
        # Keep the portable archive separate from both native repositories.
        export = source.root / "export"
        export.mkdir(mode=0o700)
        archive = inputs / "source.afe"
        ring = keyring(inputs / "archive.json", "recovery")
        endpoint = (
            source.data_urls[0]
            if backend == "quepaxa"
            else source.metadata_admin_urls[source.wait_for_metadata_work_owner()]
        )
        cli(
            work,
            "backup",
            "--table",
            case.table,
            "--connection",
            backup.BACKUP_CONNECTION,
            "--url",
            endpoint,
            "--backup-id",
            f"{backend}-encrypted-portable",
            "--location",
            export.as_uri(),
            "--out",
            archive,
            "--keyring",
            ring,
            "--cipher",
            "aes256-gcm",
            timeout=210,
        )
    finally:
        source.stop()
    assert not export.exists()
    return archive, ring


def _recover(target, session, case, inputs, cli, archive, ring, offline, *, controller):
    repository = inputs / "staging"
    repository.mkdir(mode=0o700)
    operation = ReplicaOperation(
        target,
        session,
        cli,
        (
            "restore",
            "--input",
            archive,
            "--location",
            repository.as_uri(),
            "--table",
            case.table,
            "--connection",
            backup.BACKUP_CONNECTION,
        ),
        ring,
        file_sha256(archive).hex(),
        case.table,
        quepaxa_samples=backup._quepaxa_catalog_samples,
        controller=controller,
    )
    before, successor = take_over(operation)
    published = only_publication(operation, successor)

    def read_cut():
        topology = backup.wait_until(
            lambda: target.fully_replicated_topology(case.table, shard_count=3),
            timeout_s=90,
        )
        assert topology
        backup._assert_group_local_rows(
            target, topology, case.rows, consistency="read_index"
        )
        url = f"{target.data_api_urls[0]}/tables/{case.table}"
        schema = None
        if case.mode == "relational":
            schema = backup._check_response(session.get(url, timeout=5))["schema"][
                "version"
            ]
        assert_index_rows(
            session.post,
            url,
            case.rows,
            schema_version=schema,
            text_index=VOTER_TEXT_INDEX,
        )
        return topology

    topology = read_cut()
    # The ordinary migration also checks cancelled generations. This target
    # has exactly one admitted job, so only its live generations can exist.
    migration = Migration(
        case, Evidence(target.backend, case.mode), controller=controller
    )
    migration.cancelled_groups = {node: set() for node in target.data_node_ids}
    migration.wait_for_release(target, topology)
    for process in (*target.data_procs, *target.metadata_procs):
        process.kill()
    for process in (*target.data_procs, *target.metadata_procs):
        process.wait(timeout=10)
    stores = backup._assert_table_protection(
        target, topology[1], [row["body"].encode() for row in case.rows.values()]
    )
    assert len(stores) == len(target.data_node_ids) * (2 + 4 * len(topology[1]))
    # Preserve the archive and old key while making the original inputs and
    # staged repository unavailable to the cold target and controller.
    detached = inputs.rename(inputs.with_name("retained-inputs"))
    target.remount_stopped_volume(offline)
    assert not inputs.exists()
    assert (
        file_sha256(detached / archive.name).hex()
        == operation.verified["archive_sha256"]
    )
    target.restart_crashed_nodes(metadata=True, indices=range(3))
    target.restart_crashed_nodes(metadata=False, indices=range(3))
    assert read_cut() == topology
    receipt = operation.confirm_restart()
    assert receipt["envelopes_sha256"] == operation.publication["envelopes_sha256"]
    assert only_publication(operation, successor) == published
    return dict(
        backend=target.backend,
        mode=case.mode,
        plan_sha256=backup.canonical_json_sha256(operation.plan),
        job_id=operation.job_id,
        initial=[before.owner.index + 1, before.owner.epoch, before.number],
        successor=[successor.owner.index + 1, successor.owner.epoch, successor.number],
        published_tables=published["published_table_count"],
        table_manifest_sha256=published["table_manifest_sha256"],
        placement_sha256=receipt["placement_sha256"],
        cold_recovery=receipt["cold_recovery"],
    )


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend,mode",
    [
        pytest.param(
            backend,
            mode,
            id=name,
            marks=pytest.mark.skipif(
                backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        )
        for name, (backend, mode) in CASES.items()
        if backend in ("raft", "quepaxa")
    ],
)
def test_controller_migration_survives_metadata_takeover(
    request, monkeypatch, backend, mode
):
    binary = backup.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(backup.DEFAULT_ANTFLY_BIN))
    )
    with (
        migration_disks("replica-takeover") as (controller, work, offline),
        requests.Session() as session,
    ):
        assert Path(binary).is_file() and work.is_mount()
        case = Workload(mode, "takeover_fixture")
        session.trust_env = False
        backup._isolate_owner_workspace(monkeypatch, work)
        for setting in (
            "ANTFLY_RAFT_CHECKPOINT_ENTRIES",
            "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE",
            "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE",
        ):
            monkeypatch.delenv(setting, raising=False)
        cli = recovery_cli(binary)
        inputs = work / "inputs"
        inputs.mkdir(mode=0o700)
        archive, ring = _portable_input(
            binary, backend, session, work, case, inputs, cli
        )
        target = backup.ThreeByThreeBackupCluster(
            binary,
            backend=backend,
            root_parent=work,
            protect_primary=True,
            protect_raft_transfer=backend == "raft",
            protect_raft_wal=backend == "raft",
            protect_quepaxa_replica=backend == "quepaxa",
            repair_placements=backend == "quepaxa",
        )
        try:
            assert target.backend == target.data_backend == backend
            evidence = _recover(
                target,
                session,
                case,
                inputs,
                cli,
                archive,
                ring,
                offline,
                controller=controller,
            )
        finally:
            target.stop()
    record_volume_evidence(request, migration_remount=True)
    request.node.user_properties.append(
        ("replica_takeover", json.dumps(evidence, sort_keys=True))
    )
