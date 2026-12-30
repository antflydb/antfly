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

"""Publish and independently authenticate the base for a restored Raft learner."""

import re
import secrets
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import test_backup_restore as backup
from encryption_qualification import range_rows
from recovery_files import assert_no_cleartext


def _latest(target, node, group):
    replica = target._data_volume(node) / f"data-{node}-replicas"
    snapshots = replica / f"group-{group}" / f"node-{node}" / "snapshots"
    return max(
        (
            (int(path.name.split("-")[1]), path)
            for path in snapshots.glob("state-*.snap")
        ),
        default=(0, None),
    )


def _verify_cut(target, node, group, path, markers):
    volume = target._data_volume(node)
    replica = volume / f"data-{node}-replicas"
    identity = (replica / "root_identity.checkpoint").read_bytes()
    assert identity.startswith(b"AFROOTI1") and len(identity) == 32
    ((_, owner),) = backup._raft_wal_directories(replica, node, (group,), identity)
    env = target.process_env | target.voter_consensus_keyrings.get(node, {})
    wal = Path(env["ANTFLY_RAFT_WAL_KEYRING"])
    transfer = Path(env["ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING"])
    scope = env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]

    # Snapshot payloads are immutable. Pin this exact publication on the
    # encrypted volume while a separate CLI verifies both layers offline.
    with TemporaryDirectory(dir=volume, prefix="checkpoint-") as directory:
        pinned = Path(directory) / path.name
        try:
            pinned.hardlink_to(path)
        except FileNotFoundError:
            # A newer checkpoint removed this one before the pin.
            return None
        assert_no_cleartext(pinned, markers)
        report = backup._raft_snapshot_command(
            target.cli_binary, pinned, owner, wal, transfer=transfer, scope=scope
        )
        assert report["format"] == "raft_snapshot" and report["cipher"] == "aes256-gcm"
        backup._raft_snapshot_command(
            target.cli_binary,
            pinned,
            owner,
            wal,
            transfer=transfer,
            scope=secrets.token_hex(16),
            reject=True,
        )
        return {
            "group": group,
            "node": node,
            "index": report["index"],
            "term": report["term"],
            "sha256": report["sha256"],
        }


def _compaction_deferrals(target, offsets, missing):
    # Only report fixed engine stages and allow-listed error tags from this
    # priming run. The node logs can also contain keys and document payloads.
    events = re.compile(
        rb"(Raft directory compaction deferred|raft snapshot compaction "
        rb"(?:(?:candidate|preparation|term lookup|publish) deferred|build failed)) "
        rb"group_id=([0-9]{1,20}) (?:applied_index=[0-9]+ )?(?:attempt=[0-9]+ )?"
        rb"err(?:or)?=([A-Za-z0-9]+)\b"
    )
    known = {
        b"AppliedSnapshotIndexMismatch",
        b"InvalidSnapshot",
        b"NotLeader",
        b"StoreRootEnrollmentChanged",
        b"InvalidPrimaryKeyPolicyBinding",
        b"StorageBusy",
        b"StorageKernelFailure",
        b"RaftApplyWriterUnavailable",
        b"OnlineSourcePinPending",
        b"ResourceBudgetExceeded",
        b"Timeout",
        b"StorageReadTemporarilyUnavailable",
        b"SnapshotTransferProtocolUpgradeRequired",
    }
    counts = {}
    for node, path in zip(target.data_node_ids, target.data_log_paths, strict=True):
        with path.open("rb") as stream:
            stream.seek(max(offsets[node], path.stat().st_size - (256 << 10)))
            for phase, raw_group, error in events.findall(stream.read()):
                group = int(raw_group)
                if group in missing:
                    name = error.decode() if error in known else "other"
                    key = (node, group, phase.decode(), name)
                    counts[key] = counts.get(key, 0) + 1
    return counts


def _placement_state(target, missing):
    # Observe metadata only on failure. Do not log the records, bootstrap
    # sources, identifiers outside this fixture, or a failed HTTP response.
    modes = {
        "empty",
        "persisted",
        "fetch_snapshot",
        "quepaxa_genesis",
        "native_raft_return",
    }
    states = {
        "planned",
        "bootstrapping",
        "replaying",
        "cutover_ready",
        "serving",
        "draining",
        "retiring",
    }
    placements = {group: [] for group in sorted(missing)}
    try:
        response = target.metadata_snapshot_response(0, request_timeout_s=3)
        if response.status_code != 200:
            return "placement unavailable"
        for item in response.json()["placement_intents"]:
            record = item["record"]
            group = record["group_id"]
            if group not in missing:
                continue
            mode = record.get("bootstrap_mode")
            state = item.get("serving_state")
            node = record.get("local_node_id")
            placements[group].append(
                {
                    "node": node if node in target.data_node_ids else None,
                    "bootstrap": mode if mode in modes else "other",
                    "backup": record.get("backup_restore_bootstrap") is not None,
                    "snapshot": record.get("snapshot_bootstrap") is not None,
                    "initial_fk": bool(record.get("initial_fk_root_generation")),
                    "replica": bool(record.get("replica_id")),
                    "state": state if state in states else "other",
                    "learners": len(item.get("learner_node_ids") or []),
                    "relocation": bool(item.get("relocation_generation")),
                    "relocation_applied": bool(item.get("relocation_applied_sequence")),
                    "source_node": bool(item.get("relocation_source_node_id")),
                    "source_store": bool(item.get("relocation_source_store_id")),
                }
            )
    except (backup.requests.RequestException, KeyError, TypeError, ValueError):
        return "placement unavailable"
    return placements


def prime_raft_checkpoints(target, session, table, topology, rows, markers):
    """Cover each imported base with a fresh cut before the first drain."""
    assert target.backend == target.data_backend == "raft"
    table_id, groups = topology
    expected = dict(rows)
    probes = list(markers)
    nodes = target.data_node_ids
    gateways = dict(zip(nodes, target.data_api_urls, strict=True))
    offsets = {
        node: path.stat().st_size
        for node, path in zip(nodes, target.data_log_paths, strict=True)
    }
    ranges = [
        r
        for r in target.last_metadata_snapshots[0]["ranges"]
        if r["table_id"] == table_id
    ]
    leaders = {group: set() for group in groups}

    def leader(group):
        status = target.wait_for_group_leader(group)
        node = int(status["leader_store_id"])
        assert node in gateways
        leaders[group].add(node)
        return node

    def append_sentinels():
        # Never overwrite a restored key. Advance every range through the
        # current owner and wait for its mixed indexes as well as the write.
        batch = range_rows("checkpoint")
        assert batch.keys().isdisjoint(expected)
        for key, row in batch.items():
            (group,) = [
                r["group_id"]
                for r in ranges
                if r["start_key"] <= key
                and (r["end_key"] is None or key < r["end_key"])
            ]
            backup._batch_cluster_docs_when_writable(
                target,
                session,
                table,
                inserts={key: row},
                api_url=gateways[leader(group)],
                sync_level="full_index",
            )
            probes.extend(backup._retained_row_markers(row))
        expected.update(batch)
        # This helper also requires the batch to span the exact group set.
        backup._assert_group_local_rows(
            target, topology, batch, consistency="read_index"
        )

    # Take the high-water mark after the first ReadIndex checks. Require
    # a newer publication even if the first batch already triggered a cut.
    append_sentinels()
    floor = {
        group: max(_latest(target, node, group)[0] for node in nodes)
        for group in groups
    }
    receipts = {}

    def published():
        target.assert_processes_alive()
        for group in sorted(groups - receipts.keys()):
            # Compaction grants are term- and roster-specific. Metadata can
            # still name the former leader after a rolling restart. Discover
            # files on every voter and refresh the leader at publication.
            candidates = {node: _latest(target, node, group) for node in nodes}
            if all(index <= floor[group] for index, _ in candidates.values()):
                continue
            node = leader(group)
            index, path = candidates[node]
            if index <= floor[group]:
                continue
            # Only an authenticated publication for this group counts.
            receipt = _verify_cut(target, node, group, path, probes)
            if receipt is not None:
                assert receipt["index"] == index
                receipts[group] = receipt
        return receipts.keys() == groups

    # A candidate submitted before a live directory grant is dropped; an
    # idle group without a learner does not enqueue another one. Drive new
    # proposals beyond the one-second probe backoff, then give the shared
    # asynchronous compactor a quiet window to finish its final candidates.
    deadline = time.monotonic() + 90
    for _ in range(12):
        append_sentinels()
        if backup.wait_until(published, timeout_s=5, interval_s=0.25):
            break
        if time.monotonic() >= deadline - 30:
            break
    if receipts.keys() != groups:
        backup.wait_until(
            published, timeout_s=max(0, deadline - time.monotonic()), interval_s=0.25
        )
    missing = groups - receipts.keys()
    assert not missing, (
        "no fresh encrypted Raft checkpoint for restored groups",
        {
            group: {
                "floor": floor[group],
                "leaders": sorted(leaders[group]),
                "latest": {node: _latest(target, node, group)[0] for node in nodes},
            }
            for group in sorted(missing)
        },
        _compaction_deferrals(target, offsets, missing),
        _placement_state(target, missing),
    )
    backup._assert_group_local_rows(
        target, topology, expected, consistency="read_index"
    )
    return expected, probes, [receipts[group] for group in sorted(groups)]
