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
import re
import secrets
import struct
import time
from collections import Counter
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
from conftest import internal_service_headers
from e2e_scheduler import e2e_resource
from helpers import wait_until
from recovery_files import assert_voter_no_cleartext, file_sha256, vector_markers
from replication_recovery_workload import assert_generated_coverage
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
    assert staged.keys() <= generations.keys()
    with pytest.raises(ValueError) as error:
        list(secondary_members(generations, {primary: {}}, {journal}))
    assert str(error.value) in {
        f"unfinished secondary index publication: {path}" for path in staged
    }
    assert current.read_bytes() == data
    assert all(path.read_bytes() == payload for path, payload in staged.items())
    return staged


def test_interrupted_journal_publication_preserves_both_writes(tmp_path):
    primary = tmp_path.resolve() / "table-db"
    journal = primary / "change_journal"
    wal = journal / "wal"
    wal.mkdir(parents=True)
    for path in (
        primary / "directory.key",
        journal / "directory.key",
        journal / "manifest.bin",
    ):
        path.write_bytes(b"enrolled")
    (journal / "wal.protection").write_bytes(bytes(64))
    data = bytes(16) + struct.pack("<Q", 1) + bytes(44)
    (wal / "index").write_bytes(data)
    staged = _interrupt_journal_publication(primary)
    assert staged == {
        wal / "index.tmp-87123": data[: len(data) // 2],
        wal / "index.tmp-87124": data,
    }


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
    monkeypatch,
    protected_index_cluster,
    rate_limited_openai_embedder,
    backend,
):
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    provider = rate_limited_openai_embedder
    provider.allow_all_requests()
    with protected_index_cluster(
        backend,
    ) as cluster:
        with requests.Session() as session:
            cut = _recover_mixed_indexes(cluster, session, provider)
    assert provider.stats() == cut


def _rotate_rejoining_consensus(cluster, node, group, markers):
    """Give the stopped voter independent WAL and apply keys before catch-up."""
    assert cluster.data_procs[cluster.data_node_ids.index(node)].poll() is not None
    root = cluster._data_volume(node) / f"data-{node}-replicas"
    inventory = []
    backups._assert_table_protection(
        cluster, (group,), markers, selected_nodes=(node,), inventory=inventory
    )
    targets = [row for row in inventory if backups._is_replica_store(row[0])]
    roles = ("wal", "data")
    settings = {
        role: f"ANTFLY_{cluster.backend.upper()}_{role.upper()}_KEYRING"
        for role in roles
    }
    original = {role: cluster.root / f"{role}-keyring.json" for role in roles}
    # One group WAL, one group projection and the shared apply root. Never
    # apply a fixture rotation to an externally supplied profile.
    assert Counter(Path(row[2]) for row in targets) == {
        original["wal"]: 1,
        original["data"]: 2,
    }
    assert all(row[3]["wrapping_key_id"] == "test" for row in targets)
    assert {path / "directory.key" for path, *_ in inventory} == set(
        root.rglob("directory.key")
    )
    ids = {role: f"rejoined-{node}-{role}" for role in roles}
    successors = {
        role: keyring(cluster.root / f"{ids[role]}.json", ids[role]) for role in roles
    }
    snapshots = set()
    receipts = {}
    by_ring = {ring: role for role, ring in original.items()}
    for entry in targets:
        role = by_ring[Path(entry[2])]
        receipt = backups._rewrap_index_store(
            cluster, entry, successors[role], ids[role], snapshots
        )
        receipts[entry[0] / "directory.key"] = receipt["sha256"]
    if cluster.backend == "raft":
        assert snapshots == set(root.rglob("*.snap"))
    # Keep the catalog, transfer profile and surviving majority on their
    # existing credentials. Publish the override only after both roles verify.
    cluster.voter_consensus_keyrings.setdefault(node, {}).update(
        {setting: str(successors[role]) for role, setting in settings.items()}
    )
    return receipts, {successors[role]: ids[role] for role in roles}


def _rotate_mixed_voter(cluster, group, node, markers, key_ids):
    """Rewrap both storage layers while this voter is durably stopped."""
    assert node not in cluster.voter_primary_keyrings
    replica = cluster._data_volume(node) / f"data-{node}-replicas"
    primary = replica / f"group-{group}/table-db"
    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    consensus, consensus_ids = _rotate_rejoining_consensus(
        cluster, node, group, markers
    )
    key_id = f"rejoined-{node}-primary"
    successor = keyring(cluster.root / f"{key_id}.json", key_id)
    receipts, inspect = backups._rewrap_replacement_primary(
        cluster, group, node, ring, successor
    )
    assert len(consensus) == len(receipts) == 3
    cluster.voter_primary_keyrings[node] = successor
    key_ids[successor] = key_id
    key_ids.update(consensus_ids)

    def audit_rotation():
        for path, digest in consensus.items():
            assert file_sha256(path).hex() == digest
        for name, receipt in receipts.items():
            assert (
                file_sha256(replica / name / "directory.key").hex() == receipt["sha256"]
            )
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
            key_id,
        )
        backups._assert_independent_journals(
            copies, {row["ref"]: row for row in report["copies"]}
        )

    return audit_rotation, len(consensus) + len(receipts)


def _finish_mixed_rotation(cluster, rotate, check, surviving):
    """After 5 and 6 reopen, rotate 4, then stop 5 only after 4 catches up."""
    steps = []
    for index in (0, 1):
        if index == 1:
            cluster.data_procs[index].kill()
            cluster.data_procs[index].wait(timeout=10)
            surviving = check((0, 2))
        node = cluster.data_node_ids[index]
        count = rotate(node)
        cluster.restart_crashed_node(metadata=False, index=index)
        steps.append(
            dict(
                voter=node,
                envelopes=count,
                surviving=surviving,
                reopened=check((0, 1, 2)),
            )
        )
    return steps


@pytest.mark.parametrize("failure", [None, "rotate", "reopen", "read", "quorum"])
def test_mixed_rejoin_rotation_requires_recovery_before_next_stop(failure):
    from types import SimpleNamespace
    from unittest.mock import Mock

    live = {1, 2}
    calls = []

    def stop():
        assert live == {0, 1, 2}
        live.remove(1)
        calls.append("stop 5")

    def rotate(node):
        assert node - 4 not in live and len(live) == 2
        calls.append(f"rotate {node}")
        if failure == "rotate":
            raise ValueError(failure)
        return 6

    def reopen(*, metadata, index):
        assert not metadata and index not in live
        calls.append(f"reopen {index + 4}")
        if failure == "reopen":
            raise ValueError(failure)
        live.add(index)

    def check(voters):
        assert live == set(voters)
        calls.append("quorum" if len(live) == 2 else "read")
        if failure == calls[-1]:
            raise ValueError(failure)
        return [4 + voter for voter in voters]

    cluster = SimpleNamespace(
        data_node_ids=(4, 5, 6),
        data_procs=[None, Mock(kill=stop), None],
        restart_crashed_node=reopen,
    )
    if failure:
        with pytest.raises(ValueError, match=failure):
            _finish_mixed_rotation(cluster, rotate, check, [5, 6])
        assert "rotate 5" not in calls
        assert ("stop 5" in calls) == (failure == "quorum")
        return
    assert _finish_mixed_rotation(cluster, rotate, check, [5, 6]) == [
        dict(voter=4, envelopes=6, surviving=[5, 6], reopened=[4, 5, 6]),
        dict(voter=5, envelopes=6, surviving=[4, 6], reopened=[4, 5, 6]),
    ]
    assert calls == [
        "rotate 4",
        "reopen 4",
        "read",
        "stop 5",
        "quorum",
        "rotate 5",
        "reopen 5",
        "read",
    ]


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
    ranges = _ranges(cluster, topology)
    keys = [secrets.token_hex(24) for _ in range(6)]
    old, new, anchor, extra, first_source, second_source = keys
    markers = backups._retained_row_markers(dict(enumerate(keys)))
    for i in (7, 31, 13):
        markers.extend(vector_markers(struct.pack("<8f", *_leann_vector(i))))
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
        postings = _check_local_postings(
            cluster,
            session,
            topology,
            ranges,
            voters,
            {
                "profiles": (_leann_vector(7), profiles),
                "generated": ([1.0, 1.0, 0.0], generated),
            },
            retired,
            time.monotonic() + 45,
            phase="rejoin",
        )
        for i in voters:
            backups._wait_for_active_leann(
                cluster, group, cluster.data_node_ids[i], "profiles"
            )
            assert_generated_coverage(
                session, cluster.data_api_urls[i], table, len(rows), len(generated)
            )
        return postings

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

    key_ids = {
        Path(
            cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_{role}_KEYRING"]
        ): "test"
        for role in ("PRIMARY", "WAL", "DATA")
    }
    audits = {}

    def rotate(node):
        assert node not in audits
        audit, count = _rotate_mixed_voter(cluster, group, node, markers, key_ids)
        audits[node] = audit
        return count

    def audit_rotation():
        assert set(audits) == set(cluster.data_node_ids)
        for audit in audits.values():
            audit()

    # Voter 6 misses both replacements. Verify the surviving majority
    # before rotating its six directories and interrupting its journal.
    node = cluster.data_node_ids[2]
    cluster.data_procs[2].kill()
    cluster.data_procs[2].wait(timeout=10)
    surviving = check((0, 1))
    envelope_count = rotate(node)
    replica = cluster._data_volume(node) / f"data-{node}-replicas"
    primary = replica / f"group-{group}/table-db"
    staged = _interrupt_journal_publication(primary)
    assert_voter_no_cleartext(cluster._data_volume(node), node, markers)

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
    first = check((0, 2))
    assert all(not path.exists() for path in staged)
    profiles[extra] = 13
    write({extra: _leann_doc("profiles", 13)}, offline=(1,))
    check((0, 2))
    cluster.restart_cold_majority(metadata=False, voters=(1, 2))
    second = check((1, 2))
    assert provider.stats() == cut

    rotation_checks = [
        dict(voter=node, envelopes=envelope_count, surviving=surviving, reopened=first)
    ]

    def check_reopened(voters):
        postings = check(voters)
        assert provider.stats() == cut
        return postings

    rotation_checks.extend(
        _finish_mixed_rotation(cluster, rotate, check_reopened, second)
    )
    recovery = _recover_placement_indexes(
        cluster,
        topology[1],
        markers,
        check_reopened,
        audit_rotation=audit_rotation,
        raft_key_ids=key_ids if cluster.backend == "raft" else None,
    )
    restored = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert restored == topology, cluster.debug_logs()
    assert _ranges(cluster, restored) == ranges
    cluster.mixed_index_recovery = dict(
        recovery,
        groups=list(ranges),
        quorums=[first, second],
        rotation_checks=rotation_checks,
    )
    return cut


def _ranges(cluster, placement):
    table_id, groups = placement
    settled = None
    for snapshot in cluster.last_metadata_snapshots:
        assert snapshot is not None, "missing placement metadata snapshot"
        ranges = sorted(
            (r for r in snapshot["ranges"] if r["table_id"] == table_id),
            key=lambda r: r["start_key"],
        )
        assert len(ranges) == len(groups) and {r["group_id"] for r in ranges} == groups
        if ranges[0]["start_key"] != "" or ranges[-1]["end_key"] is not None:
            pytest.fail("ranges do not cover the original keyspace")
        if not all(
            left["end_key"] == right["start_key"] > left["start_key"]
            for left, right in zip(ranges, ranges[1:])
        ):
            pytest.fail("missing or overlapping range")
        current = {r["group_id"]: (r["start_key"], r["end_key"]) for r in ranges}
        if settled is not None and current != settled:
            pytest.fail("metadata replicas disagree on range ownership")
        settled = current
    assert settled
    return settled


def _owned(keys, bounds):
    start, end = bounds
    return {key for key in keys if start <= key and (end is None or key < end)}


def _ownership_error(hits, expected, retired):
    # Report counts only. Document IDs, vectors and bodies remain private.
    counts = Counter(backups._source_id(hit) for hit in hits)
    if counts == Counter(expected):
        return None
    return (
        f"owned={len(expected)} observed={len(hits)} missing={len(expected - counts.keys())} "
        f"duplicate={sum(n - 1 for n in counts.values())} "
        f"retired={len(retired & counts.keys())} "
        f"unowned={len(counts.keys() - expected - retired)}"
    )


# Only classify fixed text returned by internalGroupErrorResponse. Never
# report arbitrary response bodies from an owner or an intermediary.
_POSTING_UNAVAILABLE = {
    b"group leader unavailable": "GroupLeaderUnavailable",
    b"storage read temporarily unavailable": "StorageReadTemporarilyUnavailable",
    b"temporarily unavailable": "Unavailable",
    b"ReadIndexTimeout": "ReadIndexTimeout",
    b"CapacityUnavailable": "CapacityUnavailable",
    b"IndexRebuilding": "IndexRebuilding",
    b"IncompletePublishedSnapshot": "IncompletePublishedSnapshot",
    b"GenerationTransitionActive": "GenerationTransitionActive",
    b"RestoreStagingInProgress": "RestoreStagingInProgress",
    b"EnrichmentRetryInProgress": "EnrichmentRetryInProgress",
    b"MetricNotReady": "MetricNotReady",
    b"MetricStale": "MetricStale",
}


def _check_local_postings(
    cluster, session, placement, ranges, voters, indexes, retired, deadline, *, phase
):
    # Routed top-k can hide duplicate or foreign postings. Probe each group
    # directly and leave room for a stale posting alongside all live owners.
    (physical,) = [
        item["name"]
        for item in cluster.last_metadata_snapshots[0]["tables"]
        if item["table_id"] == placement[0]
    ]
    assert set(ranges) == placement[1] and ranges and indexes and voters
    pending = {}
    for pos, (group, bounds) in enumerate(ranges.items()):
        side = ("left-parent", "right-child")[pos] if phase == "split" else pos
        for name, (vector, sources) in indexes.items():
            expected = _owned(sources, bounds)
            label = f"group={group} side={side} index={name}"
            if not expected or (phase == "split" and len(expected) != 1):
                pytest.fail(f"{label} unexpected owner count={len(expected)}")
            for i in voters:
                url = (
                    f"{cluster.data_urls[i]}/internal/v1/groups/{group}/tables/"
                    f"{quote(physical, safe='')}/query"
                )
                node = cluster.data_node_ids[i]
                pending[f"{label} node={node}"] = (url, name, expected, group, node)

    # A short final poll may time out after a long run of HTTP 503s.
    # Retain bounded per-probe counts so a deadline cannot hide that history.
    attempts = {label: {} for label in pending}
    mismatches = {}
    observed = {}

    def observe(label, outcome):
        counts = attempts[label]
        counts[outcome] = counts.get(outcome, 0) + 1

    def settled():
        for label, (url, name, expected, group, node) in list(pending.items()):
            remaining = deadline - time.monotonic()
            # Give each pending voter a share of this round. The replica
            # needs the same bound as the HTTP client so an abandoned
            # probe cannot keep waiting for a storage owner on the peer.
            timeout = min(5, remaining / len(pending))
            timeout_ms = int(timeout * 1000)
            if timeout_ms <= 0:
                return False
            vector, sources = indexes[name]
            try:
                response = session.post(
                    url,
                    headers={
                        "Authorization": None,
                        **internal_service_headers(),
                        "X-Antfly-Timeout-Ms": str(timeout_ms),
                    },
                    json={
                        "embeddings": {name: vector},
                        "indexes": [name],
                        "limit": max(4, len(sources) + len(retired) + 1),
                    },
                    timeout=timeout,
                    allow_redirects=False,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                observe(label, type(exc).__name__)
                continue
            if response.status_code in (404, 409, 503):
                outcome = f"HTTP {response.status_code}"
                if response.status_code == 503:
                    if reason := _POSTING_UNAVAILABLE.get(response.content):
                        outcome += f" {reason}"
                observe(label, outcome)
                continue
            if response.status_code != 200:
                pytest.fail(f"{label} HTTP {response.status_code}")
            (result,) = response.json()["responses"]
            if result.get("error"):
                pytest.fail(f"{label} group query failed")
            hits = result["hits"]["hits"]
            error = _ownership_error(hits, expected, retired)
            if error:
                observe(label, "ownership mismatch")
                mismatches[label] = error
            else:
                # Only a complete, exact owner match contributes evidence.
                # Never retain document IDs, query vectors or response bodies.
                observed.setdefault((group, node), {})[name] = len(hits)
                del pending[label]
        return not pending

    if not wait_until(settled, timeout_s=deadline - time.monotonic(), interval_s=0.25):
        failures = {
            label: (
                attempts[label] or "not reached",
                mismatches.get(
                    label, f"owned={len(pending[label][2])} observed=unknown"
                ),
            )
            for label in pending
        }
        pytest.fail(f"{phase} postings did not settle: {failures}")
    return [[group, node, counts] for (group, node), counts in sorted(observed.items())]


def _recover_placement_indexes(
    cluster,
    groups,
    markers,
    check,
    *,
    sparse=False,
    audit_rotation=None,
    raft_key_ids=None,
):
    """Audit every active group on every disk, including unchanged ranges."""
    from recovery.encrypted_indexes import scan_interrupted_dense_postings

    assert groups and cluster.data_node_ids
    default_ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    stores = []
    for node in cluster.data_node_ids:
        ring = cluster.voter_primary_keyrings.get(node, default_ring)
        root = cluster._data_volume(node) / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        for group in sorted(groups):
            (primary, owner), (_, journal_owner) = backups._table_directory_stores(
                root, group, identity, cluster.backend
            )
            stores.append((group, node, primary, owner, ring, journal_owner))

    def scan():
        pending = set()
        notes = {}
        for node in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster._data_volume(node), node, markers)
        for _, _, primary, owner, ring, _ in stores:
            # SIGKILL may interrupt segment publication before rename. Only
            # the recovered writer may remove a staging file. Every published
            # copy still has to pass the strict stopped audit below.
            for sibling in _interrupted_text_segments(primary):
                pending.add(sibling)
                notes[sibling] = "interrupted text segment publication"
            if sparse:
                backups.verify_index_lsm(
                    cluster.cli_binary, primary, owner, ring, "terms", "sparse"
                )
            pending.update(
                scan_interrupted_dense_postings(
                    cluster.cli_binary,
                    primary,
                    owner,
                    ring,
                    "generated",
                    recovery_notes=notes,
                )
            )
        for path in sorted(pending):
            print("mixed index writer recovery", path, notes[path], flush=True)
        return pending

    stopped = []
    rotated = []

    def audit():
        from collect_vector_inventory import collect

        backups._assert_table_protection(
            cluster, groups, markers, raft_key_ids=raft_key_ids
        )
        if audit_rotation is not None:
            audit_rotation()
        replicated = cluster.backend == "quepaxa"
        for group, node, primary, owner, ring, journal_owner in stores:
            backups.verify_leann_files(
                cluster.cli_binary,
                primary,
                owner,
                ring,
                "profiles",
                replicated=replicated,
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
            if sparse:
                backups.verify_sparse_inventory([primary], copies)
            backups.verify_leann_inventory(
                [primary],
                copies,
                "profiles",
                replicated=replicated,
                binary=cluster.cli_binary,
                keyring_profiles={"primary": {"keyring": ring}},
            )
            stopped.append([group, node])
            if ring != default_ring:
                assert audit_rotation is not None
                rotated.append([group, node])
        for group in sorted(groups):
            backups._assert_leann_voter_binding(
                cluster, group, cluster.data_node_ids[2], cluster.data_node_ids[0]
            )

    cold, restarts = _recover_and_audit(cluster, scan, audit, check)
    return dict(
        stopped=sorted(stopped), rotated=sorted(rotated), cold=cold, restarts=restarts
    )


def _interrupted_text_segments(primary):
    """Recognize only names generated by the atomic segment writer."""
    for path in primary.glob("indexes/*/segments/*.seg.tmp-*"):
        match = re.fullmatch(
            r"([1-9][0-9]{0,19})\.seg\.tmp-(0|[1-9][0-9]{0,19})", path.name
        )
        if (
            not match
            or max(map(int, match.groups())) >= 1 << 64
            or path.is_symlink()
            or not path.is_file()
            or any(d.is_symlink() for d in path.parents if d.is_relative_to(primary))
        ):
            raise ValueError(f"invalid text segment staging file: {path}")
        yield path


def test_interrupted_segment_publication_requires_native_recovery(tmp_path):
    folder = tmp_path / "indexes" / "body" / "segments"
    folder.mkdir(parents=True)
    (folder / "5.seg").write_bytes(b"published")
    staging = folder / "5.seg.tmp-535"
    staging.write_bytes(b"unfinished")
    assert list(_interrupted_text_segments(tmp_path)) == [staging]
    assert staging.read_bytes() == b"unfinished"
    for name in (
        "05.seg.tmp-9",
        "0.seg.tmp-0",
        "1.seg.tmp-08",
        "5.seg.tmp-18446744073709551616",
    ):
        malformed = folder / name
        malformed.touch()
        with pytest.raises(ValueError, match="invalid text segment"):
            list(_interrupted_text_segments(tmp_path))
        malformed.unlink()
    staging.unlink()
    assert list(_interrupted_text_segments(tmp_path)) == []
    assert (folder / "5.seg").read_bytes() == b"published"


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
            assert remaining, f"index still needs writer recovery: {pending}"
            return
        assert pending == set()
        audit()
        verified = True

    for remaining in range(3, -1, -1):
        cluster.restart_cold_majority(
            metadata=False, voters=voters, inspect_stopped=stopped
        )
        observed = check_reopened(voters)
        if verified:
            return observed, 4 - remaining
    raise AssertionError("stopped inventory was never verified")


@pytest.mark.parametrize(
    "case", ["settled", "replay", "persistent", "scan", "audit", "cold-read"]
)
def test_mixed_rejoin_writer_recovery_gate(case):
    from unittest.mock import Mock

    cluster = Mock()
    cluster.restart_cold_majority.side_effect = (
        lambda *, metadata, voters, inspect_stopped: inspect_stopped()
    )
    postings = Path("indexes/generated/posting-segments")
    pending = {postings / "wal-1.afpw"}
    scan = Mock(return_value=set())
    audit = Mock()
    check = Mock()
    if case == "replay":
        # Reclaiming a staging file can precede publication of the WAL tip.
        scan.side_effect = [pending | {postings / "CURRENT.tmp-905"}, pending, set()]
    elif case == "persistent":
        scan.return_value = pending
    elif case == "scan":
        scan.side_effect = ValueError("invalid frame")
    elif case == "audit":
        audit.side_effect = ValueError("invalid inventory")

    if case == "cold-read":
        check.side_effect = ValueError("invalid cold read")
        with pytest.raises(ValueError, match="invalid cold read"):
            _recover_and_audit(cluster, scan, audit, check)
        audit.assert_called_once()
    elif case == "persistent":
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
        check.side_effect = (
            ["initial", "partial", "final"] if case == "replay" else ["final"]
        )
        observed, restarts = _recover_and_audit(cluster, scan, audit, check)
        assert observed == "final"
        assert (
            restarts
            == scan.call_count
            == check.call_count
            == (3 if case == "replay" else 1)
        )
        audit.assert_called_once()


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_mixed_placement_audits_each_voter_and_keyring(tmp_path, monkeypatch, backend):
    from types import SimpleNamespace
    from unittest.mock import Mock

    import collect_vector_inventory

    volumes = {node: tmp_path / str(node) for node in (4, 5, 6)}
    groups = {11, 29}
    default, rotated = tmp_path / "default", tmp_path / "rotated"
    expected = {}
    for node, volume in volumes.items():
        replica = volume / f"data-{node}-replicas"
        replica.mkdir(parents=True)
        (replica / "root_identity.checkpoint").write_bytes(
            b"AFROOTI1" + bytes(4) + node.to_bytes(16, "little") + bytes(4)
        )
        for group in groups:
            path = replica / f"group-{group}"
            path.mkdir()
            (path / "table-directory-key.enrolled").touch()
            expected[path / "table-db"] = rotated if node == 6 else default
    cluster = SimpleNamespace(
        cli_binary=tmp_path / "antfly",
        backend=backend,
        process_env={f"ANTFLY_{backend.upper()}_PRIMARY_KEYRING": str(default)},
        voter_primary_keyrings={6: rotated},
        data_node_ids=tuple(volumes),
        data_volumes=list(volumes.values()),
        _data_volume=volumes.__getitem__,
        restart_cold_majority=lambda *, inspect_stopped, **kw: inspect_stopped(),
    )
    scan = Mock(return_value=set())
    monkeypatch.setattr(
        "recovery.encrypted_indexes.scan_interrupted_dense_postings", scan
    )
    monkeypatch.setattr(backups, "_assert_table_protection", Mock())
    monkeypatch.setattr(backups, "verify_leann_files", Mock())
    filename = "leann.replica" if backend == "quepaxa" else "leann.store"

    def select(binary, primary, owner, ring, name, *, replicated):
        assert binary == cluster.cli_binary and ring == rotated
        assert name == "profiles" and replicated == (backend == "quepaxa")
        return primary / ".repair-shadow-a/indexes/profiles" / filename

    monkeypatch.setattr(backups, "verify_active_leann", select)
    denial = SimpleNamespace(
        returncode=1,
        stdout=b"",
        stderr=b"antfly storage: rejected (error.AuthenticationFailed)\n",
    )
    rejection = Mock(return_value=denial)
    monkeypatch.setattr(backups, "subprocess", SimpleNamespace(run=rejection))
    monkeypatch.setattr(backups, "verify_vector_inventory", Mock())
    monkeypatch.setattr(backups, "verify_leann_inventory", Mock())
    monkeypatch.setattr(
        collect_vector_inventory, "collect", Mock(return_value={"copies": []})
    )
    check = Mock()
    markers = (b"private-row-marker",)
    rotation = Mock()
    raft_ids = {default: "test", rotated: "rejoined"} if backend == "raft" else None
    evidence = _recover_placement_indexes(
        cluster, groups, markers, check, audit_rotation=rotation, raft_key_ids=raft_ids
    )
    assert evidence == {
        "stopped": [[group, node] for group in sorted(groups) for node in volumes],
        "rotated": [[11, 6], [29, 6]],
        "cold": check.return_value,
        "restarts": 1,
    }
    check.assert_called_once_with((0, 1, 2))
    rotation.assert_called_once_with()
    backups._assert_table_protection.assert_called_once_with(
        cluster, groups, markers, raft_key_ids=raft_ids
    )
    for probe in (
        scan,
        backups.verify_leann_files,
        collect_vector_inventory.collect,
    ):
        assert probe.call_count == len(expected)
        assert {call.args[1]: call.args[3] for call in probe.call_args_list} == expected
    for probe in (backups.verify_vector_inventory, backups.verify_leann_inventory):
        assert probe.call_count == len(expected)
        assert {call.args[0][0] for call in probe.call_args_list} == set(expected)
    assert rejection.call_count == len(groups)
    for group, call in zip(sorted(groups), rejection.call_args_list, strict=True):
        target, _, _ = backups._leann_voter_storage(cluster, group, 6)
        peer, owner, _ = backups._leann_voter_storage(cluster, group, 4)
        assert call.args[0] == [
            cluster.cli_binary,
            "storage",
            "verify-directory-index-artifact",
            target / ".repair-shadow-a/indexes/profiles" / filename,
            peer / "directory.key",
            owner,
            default,
            "leann_graph",
            "1" if backend == "quepaxa" else "0",
            "profiles",
        ]
    # A successful receipt or failure to open the peer key is inconclusive.
    for code, output, error in (
        (0, b"{}", b""),
        (1, b"{}", denial.stderr),
        (1, b"", b"antfly storage: rejected (error.Unavailable)"),
    ):
        rejection.return_value = SimpleNamespace(
            returncode=code, stdout=output, stderr=error
        )
        with pytest.raises(AssertionError):
            backups._assert_leann_voter_binding(cluster, 11, 6, 4)
    for call in backups.verify_leann_inventory.call_args_list:
        assert call.kwargs["replicated"] == (backend == "quepaxa")
        assert (
            call.kwargs["keyring_profiles"]["primary"]["keyring"]
            == expected[call.args[0][0]]
        )


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("confirmed", [False, True])
def test_mixed_rejoin_mounts_verified_consensus_keys(
    tmp_path, monkeypatch, backend, confirmed
):
    from types import SimpleNamespace
    from unittest.mock import Mock

    settings = {
        f"ANTFLY_{backend.upper()}_{role.upper()}_KEYRING": str(
            keyring(tmp_path / f"{role}-keyring.json", "test")
        )
        for role in ("primary", "data", "wal", "data_snapshot")
    }
    cluster = SimpleNamespace(
        root=tmp_path,
        backend=backend,
        catalog_incarnation="c" * 32,
        process_env=settings.copy(),
        cli_binary=tmp_path / "antfly",
        data_volumes=[tmp_path] * 3,
        data_node_ids=(4, 5, 6),
        additional_data_ports={},
        data_procs=[Mock(), Mock(), Mock(poll=Mock(return_value=-9))],
        _data_volume=lambda node: tmp_path,
        voter_primary_keyrings={},
        voter_consensus_keyrings={},
    )
    expected = {}
    for node in cluster.data_node_ids:
        root = tmp_path / f"data-{node}-replicas"
        group = root / "group-42"
        group.mkdir(parents=True)
        (root / "root_identity.checkpoint").write_bytes(
            b"AFROOTI1" + bytes(4) + node.to_bytes(16, "little") + bytes(4)
        )
        (group / "table-directory-key.enrolled").touch()
        wal = (
            group
            / f"node-{node}"
            / ("wal" if backend == "quepaxa" else "raft-log/state-wal")
        )
        for directory, role in (
            (wal, "wal"),
            (root / "data-apply-store", "data"),
            (root / "data-apply-groups/group-42", "data"),
            (root / "api-transaction-sessions", "primary"),
            (group / "table-db", "primary"),
            (group / "table-db/change_journal", "primary"),
        ):
            directory.mkdir(parents=True)
            (directory / "directory.key").touch()
            rotated = node == 6 and role != "primary"
            name = f"rejoined-{node}-{role}" if rotated else f"{role}-keyring"
            expected[directory] = (
                tmp_path / f"{name}.json",
                name if rotated else "test",
            )
        (wal / "wal.protection").touch()
        if backend == "quepaxa":
            from blake3 import blake3

            # Exercise the membership-selected cursor and generation recheck.
            payload = b"QPC6" + struct.pack("<QQQ", 42, 1, 11) + bytes([11]) * 32
            (wal.parent / "quepaxa-applied.v1").write_bytes(
                payload + blake3(payload).digest()
            )
    monkeypatch.setattr(backups, "_assert_table_workspace", Mock())
    monkeypatch.setattr(
        backups,
        "_verify_directory_key",
        lambda binary, path, owner, keyring, expected_id: {
            "store_id": owner,
            "wrapping_key_id": expected_id,
        },
    )
    rewrap = Mock()
    monkeypatch.setattr(backups.envelope_rotation, "rewrap", rewrap)
    snapshot = Mock()
    monkeypatch.setattr(backups, "_raft_snapshot_command", snapshot)
    if backend == "raft":
        retained = (
            tmp_path
            / "data-6-replicas/group-42/node-6/snapshots/retained/committed.snap"
        )
        retained.parent.mkdir(parents=True)
        retained.touch()
    receipt = {"sha256": "f" * 64}
    verified = Mock(
        side_effect=[
            receipt,
            receipt,
            receipt if confirmed else ValueError("unverified rotation"),
        ]
    )
    monkeypatch.setattr(backups.envelope_rotation, "verified_successor", verified)
    markers = [b"private-source-token"]
    if not confirmed:
        with pytest.raises(ValueError, match="unverified rotation"):
            _rotate_rejoining_consensus(cluster, 6, 42, markers)
        assert not cluster.voter_consensus_keyrings and cluster.process_env == settings
        return
    receipts, ids = _rotate_rejoining_consensus(cluster, 6, 42, markers)
    assert cluster.process_env == settings and set(
        cluster.voter_consensus_keyrings
    ) == {6}
    assert {call.args[1] / "directory.key" for call in rewrap.call_args_list} == set(
        receipts
    )
    assert len(receipts) == 3 and set(ids.values()) == {
        "rejoined-6-data",
        "rejoined-6-wal",
    }
    if backend == "raft":
        assert snapshot.call_count == 3
        assert {call.args[1] for call in snapshot.call_args_list} == {retained}
    else:
        snapshot.assert_not_called()
    inventory = []
    backups._assert_table_protection(
        cluster,
        (42,),
        markers,
        inventory=inventory,
        raft_key_ids=ids | {Path(path): "test" for path in settings.values()},
    )
    assert {
        path: (Path(ring), receipt["wrapping_key_id"])
        for path, _, ring, receipt in inventory
    } == expected


def test_index_storage_only_is_scoped_to_the_fixture(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    import conftest
    import encrypted_volumes

    request = SimpleNamespace(
        getfixturevalue=lambda name: tmp_path,
        node=SimpleNamespace(user_properties=[]),
    )
    record = Mock()
    monkeypatch.setattr(encrypted_volumes, "record_volume_evidence", record)
    monkeypatch.setenv("ANTFLY_E2E_INDEX_STORAGE_ONLY", "1")
    monkeypatch.setenv("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES", "1")
    setup = conftest.protected_index_cluster.__wrapped__
    with pytest.raises(pytest.fail.Exception, match="cannot qualify"):
        setup(request, monkeypatch)
    monkeypatch.delenv("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES")

    def create(binary, *, backend, root_parent, **options):
        root = root_parent / "cluster"
        root.mkdir()
        env = {"TMPDIR": os.environ["TMPDIR"]}
        for role in ("PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT", "METADATA"):
            (root / role).touch()
            env[f"ANTFLY_RAFT_{role}_KEYRING"] = str(root / role)
        return SimpleNamespace(
            root=root,
            backend=backend,
            data_volumes=[root],
            process_env=env,
            voter_primary_keyrings={},
            voter_consensus_keyrings={},
            stop=Mock(),
        )

    monkeypatch.setattr(backups, "ThreeByThreeBackupCluster", create)
    with setup(request, monkeypatch)("raft") as cluster:
        backups._assert_table_workspace(cluster)
        cluster.voter_primary_keyrings[6] = tmp_path.resolve()
        with pytest.raises(AssertionError):
            backups._assert_table_workspace(cluster)
        cluster.voter_primary_keyrings.clear()
        cluster.voter_consensus_keyrings[6] = {"ANTFLY_RAFT_WAL_KEYRING": str(tmp_path)}
        with pytest.raises(AssertionError):
            backups._assert_table_workspace(cluster)
        cluster.voter_consensus_keyrings.clear()
        with monkeypatch.context() as patch:
            patch.setitem(
                cluster.process_env, "ANTFLY_RAFT_METADATA_KEYRING", str(tmp_path)
            )
            with pytest.raises(AssertionError):
                backups._assert_table_workspace(cluster)
        cluster.index_storage_workspace = None
        # The environment switch cannot waive the normal host mount check.
        with pytest.raises(AssertionError):
            backups._assert_table_workspace(cluster)
    assert request.node.user_properties == [("index_storage_only", "raft")]
    record.assert_not_called()
