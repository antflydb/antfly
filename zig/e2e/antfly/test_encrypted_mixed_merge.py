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

"""Recover generated and external vectors after Raft merge or QuePaxa rollback."""

import os
import secrets
import struct
from pathlib import Path

import pytest
import requests
import test_backup_restore as backups
from conftest import DEFAULT_ANTFLY_BIN, resolve_binary_path
from e2e_scheduler import e2e_resource
from encrypted_volumes import record_volume_evidence
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, embedded_markers
from test_encrypted_mixed_rejoin import (
    _check_generated_coverage,
    _interrupt_journal_publication,
    _recover_and_audit,
)
from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend",
    [
        "raft",
        pytest.param(
            "quepaxa",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        ),
    ],
)
def test_encrypted_mixed_merge_rejoin(
    request,
    monkeypatch,
    encrypted_owner_workspace,
    rate_limited_openai_embedder,
    backend,
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    provider = rate_limited_openai_embedder
    provider.allow_all_requests()
    cluster = backups.ThreeByThreeBackupCluster(
        binary,
        backend=backend,
        root_parent=encrypted_owner_workspace,
        protect_primary=True,
        enroll_store_roots=backend == "quepaxa",
        protect_raft_wal=backend == "raft",
        protect_raft_transfer=backend == "raft",
        protect_quepaxa_replica=backend == "quepaxa",
    )
    try:
        backups._assert_owner_device(encrypted_owner_workspace, cluster)
        with requests.Session() as session:
            cut = _merge_and_rejoin(cluster, session, provider)
    finally:
        cluster.stop()
    assert provider.stats() == cut
    record_volume_evidence(request)


def _merge_and_rejoin(cluster, session, provider):
    # Seed a unique winner in the donor, receiver and untouched range for
    # each index. The merge may remap internal row IDs on the receiver.
    generated = {"0:small": "alpha", "8:base": "beta", "z:untouched": "gamma"}
    documents = {
        key: {"content": f"{word} {secrets.token_hex(24)}"}
        for key, word in generated.items()
    }
    documents["0:large"] = {"payload": "x" * (2 * 1024 * 1024)}
    profiles = {
        f"{prefix}:{secrets.token_hex(24)}": i
        for prefix, i in zip(("0", "8", "z"), (7, 31, 13), strict=True)
    }
    old = next(iter(profiles))
    new = f"0:{secrets.token_hex(24)}"
    retired = set()
    all_voters = (0, 1, 2)

    def rankings(table, voters):
        probes = [("profiles", _leann_vector(i), key) for key, i in profiles.items()]
        probes.extend(
            ("generated", vector, key)
            for key, vector in zip(
                generated,
                ([1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]),
                strict=True,
            )
        )
        apis = [cluster.data_api_urls[i] for i in voters]
        backups._check_vector_probes(
            cluster, session, table, probes, apis=apis, retired_sources=retired
        )
        for api in apis:
            _check_generated_coverage(
                session, api, table, len(profiles) + 1, len(generated)
            )

    def seed(cluster, client, table, _documents):
        for key, i in profiles.items():
            backups._seed_cluster_docs_when_writable(
                cluster, client, table, {key: _leann_doc("profiles", i)}
            )
        rankings(table, all_voters)

    # Online merge supports direct field vectors. With generated and external
    # LEANN inputs, Raft completes a guarded merge and QuePaxa must explicitly
    # roll back without retiring the donor.
    rollback = cluster.backend == "quepaxa"
    shard_count = 3 if rollback else 2
    table = backups._exercise_online_document_merge(
        cluster,
        expect_online=False,
        expect_quepaxa_ineligible=rollback,
        documents=documents,
        indexes={
            "profiles": _leann_index_definition(),
            "generated": {
                **backups._generated_index_definition(provider, chunked=False),
                "publication_policy": "progressive",
            },
        },
        before_merge=seed,
    )
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count),
        timeout_s=90,
    )
    assert topology, cluster.debug_logs()
    table_id, groups = topology

    def placement(snapshot):
        return {
            (item["group_id"], item["start_key"], item["end_key"])
            for item in snapshot["ranges"]
            if item["table_id"] == table_id
        }

    settled = placement(cluster.last_metadata_snapshots[0])
    assert all(
        placement(snapshot) == settled for snapshot in cluster.last_metadata_snapshots
    )
    (profile_group,) = [
        item["group_id"]
        for item in cluster.last_metadata_snapshots[0]["ranges"]
        if item["table_id"] == table_id
        and item["start_key"] <= old
        and (item["end_key"] is None or old < item["end_key"])
    ]
    assert profile_group in groups
    rankings(table, all_voters)
    provider.deny_requests()
    cut = provider.stats()
    assert cut["successful_requests"] > 0

    expected = {
        key: {"body": _leann_doc("profiles", i)["body"]} for key, i in profiles.items()
    }
    expected.update(documents)

    def check(voters):
        backups._assert_group_local_rows(cluster, topology, expected, voters=voters)
        rankings(table, voters)
        for index in voters:
            backups._wait_for_active_leann(
                cluster, profile_group, cluster.data_node_ids[index], "profiles"
            )
        assert provider.stats() == cut

    check(all_voters)
    # This voter knows the final topology but misses the replacement of
    # the original donor's external vector. It must discard both staged WAL
    # indexes and join the next majority without invoking the embedder.
    node = cluster.data_node_ids[2]
    cluster.data_procs[2].kill()
    cluster.data_procs[2].wait(timeout=10)
    replica = cluster.root / f"data-{node}-replicas"
    primary = replica / f"group-{profile_group}/table-db"
    staged = _interrupt_journal_publication(primary)
    profiles[new] = profiles.pop(old)
    retired.add(old)
    batch = backups._batch_cluster_docs_when_writable(
        cluster,
        session,
        table,
        inserts={new: _leann_doc("profiles", profiles[new])},
        deletes=(old,),
        offline_data=(2,),
        sync_level="full_index",
        timeout_s=60,
    )
    assert batch is not None and batch["inserted"] == 1
    expected[new] = expected[old]
    expected[old] = None
    check((0, 1))
    cluster.restart_cold_majority(metadata=False, voters=(1, 2))
    check((1, 2))
    assert all(not path.exists() for path in staged)
    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    identity = (replica / "root_identity.checkpoint").read_bytes()
    (_, owner), (_, journal_owner) = backups._table_directory_stores(
        replica, profile_group, identity, cluster.backend
    )
    markers = backups._retained_row_markers(dict(enumerate([old, new])))
    markers.extend(backups._retained_row_markers(documents["0:small"]))
    markers.extend(embedded_markers(struct.pack("<8f", *_leann_vector(profiles[new]))))

    def scan():
        for member in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster.root, member, markers)
        return backups.verify_dense_postings(
            cluster.cli_binary, primary, owner, ring, "generated"
        )

    def audit():
        from collect_vector_inventory import collect

        backups._assert_table_protection(cluster, groups, markers)
        backups.verify_leann_files(
            cluster.cli_binary,
            primary,
            owner,
            ring,
            "profiles",
            replicated=cluster.backend == "quepaxa",
        )
        copies = collect(
            cluster.cli_binary,
            primary,
            owner,
            ring,
            profile="primary",
            journal_owner=journal_owner,
        )["copies"]
        backups.verify_vector_inventory([primary], copies)
        backups.verify_leann_inventory(
            [primary],
            copies,
            "profiles",
            replicated=cluster.backend == "quepaxa",
            binary=cluster.cli_binary,
            keyring_profiles={"primary": {"keyring": ring}},
        )

    _recover_and_audit(cluster, scan, audit, check)
    restored = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count),
        timeout_s=90,
    )
    assert restored == topology, cluster.debug_logs()
    assert all(
        placement(snapshot) == settled for snapshot in cluster.last_metadata_snapshots
    )
    check(all_voters)
    return cut
