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

"""A lagging, rewrapped voter must participate in both cold majorities."""

import json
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
from recovery_files import assert_voter_no_cleartext, embedded_markers, file_sha256
from test_encrypted_volume_recovery import keyring
from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector


def _interrupt_journal_publication(primary):
    """Leave both a torn write and a completed write awaiting rename."""
    from recovery.index_controls import secondary_members

    journal = primary / "change_journal"
    current = journal / "wal/index"
    data = current.read_bytes()
    assert len(data) > 1
    staged = {}
    for nonce, payload in enumerate((data[: len(data) // 2], data), start=87123):
        path = current.with_name(f"index.tmp-{nonce}")
        with path.open("xb") as stream:
            stream.write(payload)
        staged[path] = payload
    # The read-only collector must reject this cut and leave cleanup to
    # the writer reopening the independently protected journal.
    generations = backups.directory_envelope_members(primary)[2]
    with pytest.raises(ValueError, match="unexpected change journal member") as error:
        list(secondary_members(generations, {primary: {}}, {journal}))
    assert any(str(error.value).endswith(str(path)) for path in staged)
    assert all(path.read_bytes() == payload for path, payload in staged.items())
    return staged


def _check_generated_coverage(session, api, table, skipped, produced):
    # An external-only insert can already rank while the generated producer
    # is still publishing its skip. Retry only the status read.
    total = skipped + produced
    observed = []

    def healthy():
        try:
            response = session.get(f"{api}/tables/{table}/indexes/generated", timeout=5)
        except (requests.Timeout, requests.ConnectionError):
            return False
        if response.status_code in (404, 409, 503):
            return False
        coverage = backups._check_response(response)["status"].get("coverage") or {}
        fields = ("source_total", "covered", "skipped", "produced")
        counts = tuple(coverage.get(field) for field in fields)
        observed.append(counts)
        return (
            counts == (total, total, skipped, produced)
            and coverage.get("healthy") is True
        )

    assert wait_until(healthy, timeout_s=45), observed[-3:]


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
def test_encrypted_mixed_index_rejoin(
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
            cut = _recover_mixed_indexes(cluster, session, provider)
    finally:
        cluster.stop()
    assert provider.stats() == cut
    record_volume_evidence(request)


def _recover_mixed_indexes(cluster, session, provider):
    table = "mixed_rejoin"
    indexes = {
        "profiles": _leann_index_definition(),
        "generated": {
            **backups._generated_index_definition(provider, chunked=False),
            "publication_policy": "progressive",
        },
    }
    backups._create_cluster_table_when_admitted(
        cluster, session, table, {"num_shards": 1, "indexes": indexes}
    )
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert topology, cluster.debug_logs()
    (group,) = topology[1]
    keys = [secrets.token_hex(24) for _ in range(6)]
    old, new, anchor, extra, first_source, second_source = keys
    markers = backups._retained_row_markers(dict(enumerate(keys)))
    for i in (7, 31, 13):
        markers.extend(embedded_markers(struct.pack("<8f", *_leann_vector(i))))
    profiles = {old: 7, anchor: 31}
    retired = set()
    generated = {}

    def write(inserts, *, offline=(), deletes=()):
        batch = backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=inserts,
            deletes=deletes,
            offline_data=offline,
            sync_level="full_index",
            timeout_s=60,
        )
        assert batch is not None and batch["inserted"] == len(inserts)

    def check(voters):
        assert {
            i for i, proc in enumerate(cluster.data_procs) if proc.poll() is None
        } == set(voters)
        rows = {
            key: {"body": _leann_doc("profiles", i)["body"]}
            for key, i in profiles.items()
        }
        backups._assert_local_rows_at(
            cluster,
            cluster.last_metadata_snapshots[0],
            cluster.data_urls,
            topology,
            rows | generated | dict.fromkeys(retired),
            voters=voters,
            timeout_s=120,
        )
        probes = [("profiles", _leann_vector(i), key) for key, i in profiles.items()]
        probes.extend(
            ("generated", vector, key)
            for key, vector in zip(
                generated, ([1.0, 0.0, 0.0], [0.0, 1.0, 0.0]), strict=True
            )
        )
        backups._check_vector_probes(
            cluster,
            session,
            table,
            probes,
            apis=[cluster.data_api_urls[i] for i in voters],
            retired_sources=retired,
        )
        for i in voters:
            backups._wait_for_active_leann(
                cluster, group, cluster.data_node_ids[i], "profiles"
            )
            _check_generated_coverage(
                session, cluster.data_api_urls[i], table, len(rows), len(generated)
            )

    def publish_generated(first, second, *, offline=()):
        generated.clear()
        for key, word in ((first, "alpha"), (second, "beta")):
            generated[key] = {"content": f"{word} {secrets.token_hex(24)}"}
            markers.extend(backups._retained_row_markers(generated[key]))
        write(generated, offline=offline)

    write({key: _leann_doc("profiles", i) for key, i in profiles.items()})
    publish_generated(first_source, second_source)
    check((0, 1, 2))
    initial = provider.stats()["successful_requests"]
    assert initial > 0

    # The third voter misses both changes. Rewrap only its stores and
    # interrupt publication on its stopped journal.
    node = cluster.data_node_ids[2]
    cluster.data_procs[2].kill()
    cluster.data_procs[2].wait(timeout=10)
    replica = cluster.root / f"data-{node}-replicas"
    primary = replica / f"group-{group}/table-db"
    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    successor = keyring(cluster.root / "rejoined.json", "rejoined")
    receipts, inspect = backups._rewrap_replacement_primary(
        cluster, group, node, ring, successor
    )
    cluster.voter_primary_keyrings[node] = successor
    staged = _interrupt_journal_publication(primary)
    assert_voter_no_cleartext(cluster.root, node, markers)

    profiles[new] = profiles.pop(old)
    retired.add(old)
    write({new: _leann_doc("profiles", profiles[new])}, deletes=(old,), offline=(2,))
    publish_generated(second_source, first_source, offline=(2,))
    check((0, 1))
    provider.deny_requests()
    cut = provider.stats()
    assert cut["successful_requests"] > initial

    # Force the lagging voter into the recovery quorum. Then commit a new
    # external vector that only it can supply to the next cold majority.
    cluster.restart_cold_majority(metadata=False, voters=(0, 2))
    check((0, 2))
    assert all(not path.exists() for path in staged)
    profiles[extra] = 13
    write({extra: _leann_doc("profiles", 13)}, offline=(1,))
    check((0, 2))
    cluster.restart_cold_majority(metadata=False, voters=(1, 2))
    check((1, 2))
    assert provider.stats() == cut

    def scan():
        for member in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster.root, member, markers)
        for name, receipt in receipts.items():
            assert (
                file_sha256(replica / name / "directory.key").hex() == receipt["sha256"]
            )
        identity = (replica / "root_identity.checkpoint").read_bytes()
        _, owner = backups._table_directory_stores(
            replica, group, identity, cluster.backend
        )[0]
        return backups.verify_dense_postings(
            cluster.cli_binary, primary, owner, successor, "generated"
        )

    def audit():
        copies = json.loads(inspect("--inventory-profile", "rotated"))["copies"]
        assert any(
            row["format"] == "directory_index_control"
            and row["kind"] == "hbc_posting"
            and row.get("index_name") == "generated"
            for row in copies
        )
        backups.verify_vector_inventory([primary], copies)
        backups.verify_leann_inventory(
            [primary],
            copies,
            "profiles",
            replicated=cluster.backend == "quepaxa",
            binary=cluster.cli_binary,
            keyring_profiles={"rotated": {"keyring": successor}},
        )
        _, report = backups._audit_rotated_copies(
            cluster,
            copies,
            [replica / "api-transaction-sessions", primary],
            successor,
            "rejoined",
        )
        backups._assert_independent_journals(
            copies, {row["ref"]: row for row in report["copies"]}
        )

    def check_reopened(voters):
        check(voters)
        assert provider.stats() == cut

    _recover_and_audit(cluster, scan, audit, check_reopened)
    return cut


def _recover_and_audit(cluster, scan, audit, check_reopened):
    # Catch-up can append coverage after writer replay publishes CURRENT.
    # Only a successful physical scan may request another writer recovery.
    # A frame scan alone can never approve the stopped inventory.
    voters = (0, 1, 2)
    verified = False

    def stopped():
        nonlocal verified
        pending = scan()
        if pending:
            assert remaining, f"vector WAL still needs writer recovery: {pending}"
            return
        assert pending == set()
        audit()
        verified = True

    for remaining in range(3, -1, -1):
        cluster.restart_cold_majority(
            metadata=False, voters=voters, inspect_stopped=stopped
        )
        check_reopened(voters)
        if verified:
            return
    raise AssertionError("stopped inventory was never verified")


@pytest.mark.parametrize("case", ["settled", "replay", "persistent", "scan", "audit"])
def test_mixed_rejoin_writer_recovery_gate(case):
    from unittest.mock import Mock

    cluster = Mock()
    cluster.restart_cold_majority.side_effect = (
        lambda *, metadata, voters, inspect_stopped: inspect_stopped()
    )
    pending = {Path("wal-1.afps")}
    scan = Mock(return_value=set())
    audit = Mock()
    check = Mock()
    if case == "replay":
        scan.side_effect = [pending, pending, set()]
    elif case == "persistent":
        scan.return_value = pending
    elif case == "scan":
        scan.side_effect = ValueError("invalid frame")
    elif case == "audit":
        audit.side_effect = ValueError("invalid inventory")

    if case == "persistent":
        with pytest.raises(AssertionError, match="still needs writer recovery"):
            _recover_and_audit(cluster, scan, audit, check)
        assert scan.call_count == 4 and check.call_count == 3
        audit.assert_not_called()
    elif case in ("scan", "audit"):
        with pytest.raises(ValueError, match="invalid"):
            _recover_and_audit(cluster, scan, audit, check)
        scan.assert_called_once()
        assert audit.call_count == int(case == "audit")
        check.assert_not_called()
    else:
        _recover_and_audit(cluster, scan, audit, check)
        assert scan.call_count == check.call_count == (3 if case == "replay" else 1)
        audit.assert_called_once()
