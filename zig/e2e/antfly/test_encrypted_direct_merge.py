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

"""Recover strict field vectors and full-text segments after a two-parent statement merge."""

import os
import secrets
import struct
import time
from pathlib import Path

import pytest
import requests
import test_backup_restore as backups
from e2e_scheduler import e2e_resource
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, embedded_markers
from test_encrypted_mixed_rejoin import (
    _check_local_postings,
    _ranges,
    _recover_and_audit,
)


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
def test_encrypted_direct_merge_cold_restart(
    protected_index_cluster,
    backend,
):
    with protected_index_cluster(
        backend,
    ) as cluster:
        with requests.Session() as session:
            _merge_and_recover(cluster, session)


def _merge_and_recover(cluster, session):
    # Exactly representable f32 values with distinct leading directions keep
    # the primary round trip exact and each query's winner unambiguous.
    documents = {}
    markers = []
    probes = []
    for i, key in enumerate(("0:large", "0:small", "8:base", "z:untouched")):
        vector = [(n + 1) / 64 for n in secrets.token_bytes(8)]
        vector[i] = 16
        title = secrets.token_hex(24)
        documents[key] = {"title": title, "embedding": vector}
        probes.append(("dense", vector, key))
        markers.extend(embedded_markers(title.encode()))
        markers.extend(embedded_markers(struct.pack("<8f", *vector)))
    documents["0:large"]["payload"] = "x" * (2 * 1024 * 1024)
    terms = [doc["title"] for doc in documents.values()]

    def rankings(table, voters):
        backups._assert_document_terms(
            cluster, session, table, voters, terms, documents
        )
        backups._check_vector_probes(
            cluster,
            session,
            table,
            probes,
            apis=[cluster.data_api_urls[i] for i in voters],
        )

    voters = (0, 1, 2)
    # Strict direct vectors retain the field on the primary. LEANN and
    # sparse embeddings require a different source in the public API.
    table = backups._exercise_online_document_merge(
        cluster,
        expect_statement=True,
        indexes={
            "dense": {
                "type": "embeddings",
                "field": "embedding",
                "coverage_policy": "strict",
                "distance_metric": "cosine",
                "dimension": 8,
            },
        },
        documents=documents,
        before_merge=lambda c, client, name, docs: rankings(name, voters),
    )

    def topology():
        return cluster.fully_replicated_topology(table, shard_count=2)

    merged = wait_until(topology, timeout_s=90)
    assert merged, cluster.debug_logs()
    ranges = _ranges(cluster, merged)
    floor = backups._restored_split_statement(
        session, cluster.data_api_urls[0], table, merged[1], documents
    )

    def check(active):
        assert wait_until(topology, timeout_s=90) == merged, cluster.debug_logs()
        backups._assert_group_local_rows(cluster, merged, documents, voters=active)
        rankings(table, active)
        # Routed top-k alone can conceal stale or duplicate postings.
        assert _ranges(cluster, merged) == ranges
        _check_local_postings(
            cluster,
            session,
            merged,
            ranges,
            active,
            {"dense": ([1.0] * 8, documents)},
            set(),
            time.monotonic() + 45,
            phase="merge",
        )
        for voter in active:
            backups._restored_split_statement(
                session,
                cluster.data_api_urls[voter],
                table,
                merged[1],
                documents,
                floor=floor,
            )
        backups._wait_for_index_publication(
            cluster, merged[1], "indexes/full_text_index_v0/segments/*.seg"
        )

    check(voters)
    stores = []
    groups = merged[1]
    default_ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    for node in cluster.data_node_ids:
        root = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        ring = cluster.voter_primary_keyrings.get(node, default_ring)
        for group in groups:
            (primary, owner), (_, journal_owner) = backups._table_directory_stores(
                root, group, identity, cluster.backend
            )
            stores.append((primary, owner, ring, journal_owner))

    def scan():
        pending = set()
        for node in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster.data_volumes[node - 4], node, markers)
        for primary, owner, ring, _ in stores:
            pending.update(
                backups.verify_dense_postings(
                    cluster.cli_binary, primary, owner, ring, "dense"
                )
            )
        return pending

    def audit():
        from collect_vector_inventory import collect

        backups._assert_table_protection(cluster, groups, markers, full_text=True)
        for primary, owner, ring, journal_owner in stores:
            copies = collect(
                cluster.cli_binary,
                primary,
                owner,
                ring,
                profile="primary",
                journal_owner=journal_owner,
            )["copies"]
            backups.verify_vector_inventory([primary], copies)
            backups.verify_text_inventory([primary], copies)

    _recover_and_audit(cluster, scan, audit, check)
