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

"""Stateful public API backup and restore tests."""

from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import random
import re
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from functools import partial
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import cycle
from pathlib import Path
from typing import Literal
from urllib.parse import parse_qs, quote, urlsplit

import pytest
import requests
from conftest import (
    ANTFLY_PUBLIC_API_ROOT,
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    E2E_BACKUP_CONNECTION,
    REPO_ROOT,
    _e2e_backup_connections,
    _isolate_owner_workspace,
    _read_log_tail,
    annotate_metadata_table_names,
    antfly_public_api_url,
    internal_service_headers,
    maybe_preserve_tempdir,
    publication_retry_delay,
    ready_index_status,
    resolve_binary_path,
    setting_authority_header,
    wait_for_server,
)
from e2e_scheduler import e2e_resource
from encrypted_volumes import record_volume_evidence
from helpers import (
    assert_created_index,
    retry_index_creation,
    wait_until,
    write_private_fixture,
)
from native_debug import debuggable_command, native_stack_dumps
from port_reservations import LoopbackPortReservations
from process_lifecycle import (
    metadata_quorum_leader_id,
    quepaxa_metadata_assignment,
    quepaxa_metadata_worker,
)
from recovery_files import (
    assert_no_cleartext as _assert_markers_absent,
    assert_voter_no_cleartext,
    contains_marker,
    embedded_markers,
    file_sha256,
)
from replication_coverage import assert_catalog_outcome
from replication_recovery_workload import (
    assert_recovery_index,
    assert_strong_scan,
    assert_workload_state,
    create_recovery_index,
)

BACKUP_CONNECTION = E2E_BACKUP_CONNECTION


with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
    import collect_raft_snapshot_inventory as raft_inventory
    import collect_quepaxa_data_inventory as quepaxa_inventory
    from collect_vector_inventory import ReplicaIndexes
    from recovery import envelope_rotation
    from recovery.envelope_rotation import standalone_control_inventory
    from recovery.evidence import canonical_json_sha256, data_root_id, voter_key_index
    from recovery.key_dependency import restore_decoder_owner
    from recovery.retained_inventory import (
        restore_primary_envelopes,
        directory_envelope_members,
        restore_source_envelopes,
        restore_spool_inventory,
    )
    from recovery.quepaxa_history import collect_archive
    from recovery.quepaxa_inventory import generation_fields, select_data_wals
    from recovery.quepaxa import (
        Shard as QuePaxaShard,
        data_directories as quepaxa_data_directories,
        applied_checkpoint,
        reconcile_activation,
        reconcile_activation_chain,
        reconcile_pending,
    )
    from recovery.replica_roster import (
        LiveReplicaOwners,
        VoterReportsPending,
        PLACEMENT_FORMAT,
        placement_digest,
        raft_bootstrap_placement,
        stable_catalog_placements,
        stable_catalog_sample,
        stable_voter_reports,
    )
    from recovery.voter_rotation import require_rotated_primaries
    from recovery.rolling import prepare_restart
    from recovery.restart_files import RestartFiles
    from recovery.encrypted_indexes import (
        GraphEdge,
        verify_dense_postings,
        verify_graph_files,
        verify_graph_inventory,
        verify_index_lsm,
        verify_index_repair,
        verify_active_leann,
        verify_leann_files,
        verify_leann_inventory,
        verify_sparse_inventory,
        verify_text_inventory,
        verify_text_segments,
        verify_vector_inventory,
    )


def _table_directory_stores(root, group, identity, backend="quepaxa"):
    group_root = root / f"group-{group}"
    primary = group_root / "table-db"
    assert (group_root / "table-directory-key.enrolled").is_file()
    primary_owner = hashlib.sha256(
        b"antfly/embedded/directory-table-owner/v1\x00"
        + f"antfly/{backend}/table-root/v1/".encode()
        + identity[12:28].hex().encode()
        + group.to_bytes(8, "little")
    ).hexdigest()
    journal_owner = hashlib.sha256(
        f"antfly/{backend}/change-journal/v1\x00".encode() + primary_owner.encode()
    ).hexdigest()
    return (
        (primary, primary_owner),
        (primary / "change_journal", journal_owner),
    )


def _frozen_read(db, query, expected, retries=None):
    """Retry only complete read-only statements during cold quorum admission."""
    psycopg = pytest.importorskip("psycopg")
    assert db.autocommit and query.startswith("SELECT ")
    try:
        rows = db.execute(query).fetchall()
    except (
        psycopg.errors.SerializationFailure,
        psycopg.errors.TooManyConnections,
    ) as exc:
        if isinstance(exc, psycopg.errors.TooManyConnections) and (
            "A consistent SQL statement read is temporarily unavailable" not in str(exc)
            or json.loads(exc.diag.message_detail or "{}").get("retryable") is not True
        ):
            raise
        if retries is not None:
            retries[exc.sqlstate] = retries.get(exc.sqlstate, 0) + 1
        return False
    assert rows == expected
    return True


def _quepaxa_application(wal, group):
    """Read an applied or restored cursor. Pending installation cannot qualify."""
    cursor = (wal.parent / "quepaxa-applied.v1").read_bytes()
    application, _ = applied_checkpoint(cursor, group)
    return application


def _pin_quepaxa_archives(cluster, nodes, ready):
    scope = cluster.catalog_incarnation.encode().hex()
    name = f"{ready['group']}-{ready['predecessor_epoch']}"
    pins = {}
    for node in nodes:
        root = cluster._data_volume(node) / f"data-{node}-replicas"
        path = root / "quepaxa-history-archives" / scope / name / "archive.v1.json"
        if path.is_file():
            pins[node] = (root, path, file_sha256(path).hex())
    return pins


def _retain_quepaxa_archives(cluster, pins):
    """Copy sealed donors on the encrypted fixture volume before the next activation."""
    saved = {}
    for node, (root, manifest, digest) in pins.items():
        target = cluster.root / "retained-donors" / root.name
        copied = target / manifest.relative_to(root)
        # Published archives are immutable. The following epoch may reclaim
        # its predecessor, so keep the complete WAL and image independently.
        shutil.copytree(manifest.parent, copied.parent, symlinks=True)
        assert file_sha256(copied).hex() == digest
        saved[node] = (target, copied, digest)
    return saved


def _archive_pin(cluster, nodes, ready, node, path, digest):
    manifest = json.loads(path.read_bytes())
    config = manifest["config"]
    assert set(config["members"]) == nodes
    assert config["node"] == node
    pin = dict(
        node=node,
        voters=len(nodes),
        ready=ready,
        manifest_sha256=digest,
        compacted="snapshot" in manifest,
    )
    package = manifest.get("snapshot") or manifest.get("handoff")
    if package:
        pin.update(
            snapshot_index=package["index"],
            transfer_scope=cluster.process_env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"],
        )
    return config["application"], pin


def _audit_quepaxa_archives(cluster, histories, ring, *, retained=None):
    """Replay every sealed predecessor together against the observed activations."""
    scope = cluster.catalog_incarnation.encode().hex()
    copies, archives = [], []
    placements = []
    packages = set()
    for nodes, ready, pins in histories:
        # Replay every surviving donor, including late publications. Only
        # the superseded epoch can be reclaimed, and each original pin must
        # still have a separate retained copy with its exact manifest.
        final = _pin_quepaxa_archives(cluster, nodes, ready)
        saved = (retained or {}).get(ready["predecessor_epoch"], {})
        assert pins
        if saved:
            assert any(
                later["group"] == ready["group"]
                and later["predecessor_epoch"] == ready["predecessor_epoch"] + 1
                and later["cut"]["index"] > ready["cut"]["index"]
                for _, later, _ in histories
            )
            for node in pins.keys() - final.keys():
                assert not pins[node][1].parent.exists(), "partial history reclamation"
            assert saved.keys() == pins.keys()
            assert all(saved[n][2] == pins[n][2] for n in pins)
            assert all(final[n] == pins[n] for n in pins.keys() & final.keys())
        else:
            assert pins.items() <= final.items()
        donors = [("sealed", node, pin) for node, pin in final.items()]
        donors.extend(("retained", node, pin) for node, pin in saved.items())
        for role, node, (root, path, digest) in donors:
            ref = f"{role}-{ready['group']}-{ready['predecessor_epoch']}-{node}"
            application, pin = _archive_pin(cluster, nodes, ready, node, path, digest)
            inventory = collect_archive(root, node, scope, application, pin, ref=ref)
            copies.extend(inventory["copies"])
            placements.append((root, application, "WAL", pin))
            archives.append(path.parent)
            if "snapshot_index" in pin:
                packages.add(ref)

    base = cluster.root / "sealed-history.json"
    base.write_text(json.dumps(dict(version=1, copies=copies)))
    retiring = ["WAL", "DATA_SNAPSHOT"]
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
            base,
            "--antfly",
            cluster.cli_binary,
            "--directory-keyring",
            ring,
            "--require-key-descriptors",
            *[arg for key in retiring for arg in ("--retiring-key", key)],
            *[arg for root in archives for arg in ("--directory-envelope-root", root)],
        ],
        env=cluster.process_env,
        capture_output=True,
        timeout=90,
    )
    assert result.returncode == 1, (result.stderr[:512], result.stdout[:1024])
    report = json.loads(result.stdout)
    expected = {copy["ref"]: copy["quepaxa_history"] for copy in copies}
    for row in report["copies"]:
        assert row["status"] == "requires_key"
        assert row["quepaxa_history"] == expected[row["ref"]]
        assert ("quepaxa_transfer" in row) == (row["ref"] in packages)
    dependencies = _check_voter_fleet(base, archives, report, retiring, 1)
    resources = dependencies["scopes"][0]["resources"]
    for key, refs in (("WAL", set(expected)), ("DATA_SNAPSHOT", packages)):
        assert {
            resources[row["resource_index"]]["resource"]["ref"]
            for entry in dependencies["key_index"]
            if entry["key_reference"] == key
            for row in entry["resources"]
        } == refs
    return placements


def _placed_raft_groups(cluster):
    return {
        int(intent["record"]["group_id"])
        for snapshot in cluster.metadata_snapshots()
        if snapshot
        for intent in snapshot["placement_intents"]
    }


def _remaining_table_groups(replica, approved, group):
    # TRUNCATE can leave a predecessor enrolled on a subset of disks.
    # Never approve an unknown group just because it exists on disk.
    return {
        old
        for old in approved - {group}
        if (replica / f"group-{old}/table-directory-key.enrolled").is_file()
    }


def _check_frozen_roster(
    cluster,
    replica,
    group,
    identity,
    backend,
    retained,
    *,
    epochs=None,
    historical_groups=(),
    rotate_voter=False,
):
    """Derive the candidate inventory from disk and compare with verified owners."""
    node = int(replica.name.split("-")[1])
    root_id = identity[12:28].hex()
    if backend == "raft":
        ((wal, owner),) = _raft_wal_directories(replica, node, (group,), identity)
        voter = wal.parent.parent
        scope = cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]
        inventory = raft_inventory.collect(
            [(voter, owner, scope)],
            tables=[(voter, "PRIMARY")],
            voter_profiles=[(voter, "WAL", "DATA_SNAPSHOT")],
        )
    else:
        assert epochs[group] == 2
        shards = []
        for placed, epoch in sorted(
            (dict.fromkeys(historical_groups, 1) | epochs).items()
        ):
            wal = replica / QuePaxaShard.wal_path(placed, node, epoch)
            shards.append(
                QuePaxaShard(placed, _quepaxa_application(wal, placed), epoch)
            )
        inventory = quepaxa_inventory.collect(
            cluster.catalog_incarnation,
            [node],
            shards,
            [(str(node), replica, root_id, "WAL", "DATA", "PRIMARY")],
        )
    tables = dict(
        store
        for placed in (epochs or [group])
        for store in _table_directory_stores(replica, placed, identity, backend)
    )
    expected = {**tables, **retained}
    history, live = {}, {}
    for row in inventory["copies"]:
        if row["format"] != "directory_key" or row.get("recovery_profile") != "PRIMARY":
            continue
        path = Path(row["path"])
        if path.parent == replica / "api-transaction-sessions":
            continue
        assert expected.pop(path.parent) == row["owner"]
        assert row["sha256"] == file_sha256(path).hex()
        target = live if path.parent in tables else history
        target[row["ref"]] = row
    assert not expected
    # The collector only proposes owners. Authenticate every member and
    # require the same retirement veto in the independent fleet manifest.
    base = cluster.root / f"frozen-{group}-{node}.json"
    base.write_text(json.dumps(inventory))
    profiles = base.with_suffix(".profiles.json")
    profiles.write_text(
        json.dumps(
            {
                role: {
                    "keyring": str(
                        cluster.process_env[f"ANTFLY_{backend.upper()}_{role}_KEYRING"]
                    )
                }
                for role in ("WAL", "DATA", "PRIMARY", "DATA_SNAPSHOT")
            }
        )
    )
    coverage = replica / f"group-{group}" if backend == "raft" else replica
    verify = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
            base,
            "--antfly",
            cluster.cli_binary,
            "--keyring-profiles",
            profiles,
            "--require-key-descriptors",
            "--retiring-key",
            "PRIMARY",
            "--directory-envelope-root",
            coverage,
        ],
        env=cluster.process_env,
        capture_output=True,
        timeout=120,
    )
    report = json.loads(verify.stdout)
    assert verify.returncode == 1, (
        verify.stderr,
        report.get("directory_envelope_coverage"),
        [r for r in report["copies"] if r["status"] == "unverified"][:2],
    )
    manifest = _check_voter_fleet(
        base,
        [coverage],
        report,
        ["PRIMARY"],
        1,
        transfer_scope=scope
        if any(row["format"] == "raft_snapshot" for row in inventory["copies"])
        else None,
    )
    resources = manifest["scopes"][0]["resources"]
    indexed = {
        resources[item["resource_index"]]["resource"]["ref"]
        for key in manifest["key_index"]
        if key["key_reference"] == "PRIMARY"
        for item in key["resources"]
    }
    if backend == "quepaxa":
        packages = {
            item["ref"] for item in inventory["copies"] if "quepaxa_generation" in item
        }
        if packages:
            transfers = {
                resources[item["resource_index"]]["resource"]["ref"]
                for key in manifest["key_index"]
                if key["key_reference"] == "DATA_SNAPSHOT"
                for item in key["resources"]
            }
            assert packages <= transfers
    _assert_replica_wal_controls(inventory["copies"], report)
    controls = _assert_wal_controls(
        inventory["copies"], {row["ref"]: row for row in report["copies"]}
    )
    (cut,) = report["directory_envelope_coverage"]
    assert cut["primary_wal_refs"] == sorted(controls)
    assert history.keys() | controls <= indexed
    roster = LiveReplicaOwners()
    for scope_id, rows in (("live", live), ("history", history)):
        paths = {ref: row["path"] for ref, row in rows.items()}
        owners = {ref: row["owner"] for ref, row in rows.items()}
        roster.index_scope(scope_id, paths, replica, owners)
    member = dict(
        cluster="frozen",
        voter=str(node),
        scope_id="live",
        data_root_id=root_id,
        # Pin the configured key independently of both inventory and audit.
        # voter_key_index checks each expected ID against the opened envelope.
        stores=dict.fromkeys(live, "PRIMARY"),
    )
    assert roster.bind_member(
        member,
        {k: v["path"] for k, v in live.items()},
        {k: v["owner"] for k, v in live.items()},
        replica,
    ) == dict.fromkeys(live, node)

    # Exercise actual envelope replacement on an isolated copy on the same
    # encrypted volume. The source voter retains its original frozen keys.
    held = {
        str(path.relative_to(replica)): file_sha256(path / "directory.key").hex()
        for path in retained
        if path.name != "table-db"
        and not (path.name == "change_journal" and path.parent.name == "table-db")
    }
    assert held

    # Replay the table portion of the rolling restart decision against
    # the stopped disk before rotating or restarting any voter. The two
    # logical rosters above share one physical inventory and audit.
    identity_key = member["cluster"], member["voter"]
    # Retired groups stay in the fleet audit, outside this voter's restart.
    frozen_refs = {
        ref
        for ref, row in history.items()
        if str(Path(row["path"]).parent.relative_to(replica)) in held
    }
    assert roster.history_refs[identity_key] == {
        ("history", ref) for ref in frozen_refs
    }
    receipts = {row["ref"]: row for row in report["copies"]}
    key_index = voter_key_index(
        {"frozen": {"order": [str(node)]}},
        {identity_key: dict(member, scope_id="disk")},
        {"disk": receipts},
        history={identity_key: {("disk", ref): receipts[ref] for ref in frozen_refs}},
    )
    assert set(key_index) == {"PRIMARY"}
    assert {use["ref"] for use in key_index["PRIMARY"]} == live.keys() | frozen_refs
    assert {
        use["ref"] for use in key_index["PRIMARY"] if use.get("retained")
    } == frozen_refs
    restart_scope = dict(
        id="disk",
        audit="retained-backup-keys",
        inventory=base.name,
        inventory_sha256=file_sha256(base).hex(),
    )
    observed = RestartFiles(base.parent, [restart_scope]).check(
        "frozen", [str(node)], key_index
    )
    pinned = {path for path, _ in observed}
    for name in held:
        directory = replica / name
        assert directory / "directory.key" in pinned
        if (directory / "wal.protection").exists():
            assert directory / "wal.protection" in pinned
            assert directory / "wal/index" in pinned

    groups = sorted(set(epochs or [group]) | set(historical_groups))
    ring = Path(cluster.process_env[f"ANTFLY_{backend.upper()}_PRIMARY_KEYRING"])
    _audit_frozen_rotation_copy(cluster, replica, groups, ring, retained, held.copy())
    if not rotate_voter:
        return {}
    consensus = {}
    if backend == "quepaxa":
        consensus = _rotate_successor_consensus(
            cluster, replica, node, root_id, shards, held, profiles
        )
    return consensus | _rotate_frozen_voter(cluster, replica, groups, ring, held, node)


def _rewrap_consensus_disk(
    cluster, replica, node, root_id, shards, held, replacement, *, expect_open=False
):
    """Advance a pinned stopped rotation one envelope at a time."""
    assert (
        cluster.data_procs[cluster.data_node_ids.index(node)].poll() is None
    ) == expect_open
    plan = cluster.root / f"consensus-{node}.json"
    completion = plan.with_suffix(".completed.json")
    command = [
        sys.executable,
        "-B",
        REPO_ROOT.parent / "scripts/rewrap_stopped_consensus.py",
        "--antfly",
        cluster.cli_binary,
        "--root",
        replica,
        "--node",
        str(node),
        "--incarnation",
        cluster.catalog_incarnation,
        "--root-id",
        root_id,
    ]
    for shard in shards:
        command.extend(
            ["--shard", str(shard.group), str(shard.application), str(shard.epoch)]
        )
    successor = {}
    current = cluster.voter_consensus_keyrings.get(node, {})
    for role in ("WAL", "DATA"):
        setting = f"ANTFLY_QUEPAXA_{role}_KEYRING"
        path = replacement[role]
        command.extend(
            [
                "--" + role.lower(),
                current.get(setting, cluster.process_env[setting]),
                path,
            ]
        )
        successor[setting] = str(path)

    if expect_open:
        result = subprocess.run(
            command, env=cluster.process_env, capture_output=True, timeout=15
        )
        assert (
            result.returncode != 0 and b"voter root is still open" in result.stderr
        ), result.stderr[:256]
        assert not result.stdout and not plan.exists()
        return

    def invoke(*options):
        result = subprocess.run(
            [*command, *options],
            env=cluster.process_env,
            capture_output=True,
            timeout=90,
        )
        assert result.returncode == 0, result.stderr[:256]
        return result.stdout

    plan.write_bytes(invoke())
    approved = json.loads(plan.read_bytes())
    assert approved["compactions"]
    assert {
        k: v["sha256"] for k, v in approved.get("retained_primary", {}).items()
    } == held
    command.extend(["--plan", plan, "--expect-plan-sha256", file_sha256(plan).hex()])
    pending = set(approved["stores"])
    assert len(pending) == 1 + 2 * len(shards)
    # Lose the first response. A new process must observe exactly one change.
    invoke("--advance")
    observed = json.loads(invoke())
    while pending:
        remaining = set(observed["pending"])
        assert remaining < pending and len(pending - remaining) == 1
        pending = remaining
        if pending:
            observed = json.loads(invoke("--advance"))
    completion.write_bytes(invoke("--advance"))
    assert json.loads(completion.read_bytes()) == observed
    cluster.voter_consensus_keyrings[node] = successor

    pin = dict(
        root=str(replica),
        plan=plan.name,
        plan_sha256=file_sha256(plan).hex(),
        completion=completion.name,
        completion_sha256=file_sha256(completion).hex(),
    )
    return pin, {
        replica / name / "directory.key": row["sha256"]
        for name, row in observed["stores"].items()
    }


def _rotate_successor_consensus(
    cluster, replica, node, root_id, shards, held, profiles
):
    from test_encrypted_volume_recovery import keyring

    plan = cluster.root / f"consensus-{node}.json"
    replacement = {
        role: keyring(cluster.root / f"next-{node}-{role}.json", f"next-{node}-{role}")
        for role in ("WAL", "DATA")
    }
    pin, envelopes = _rewrap_consensus_disk(
        cluster, replica, node, root_id, shards, held, replacement
    )
    registry = json.loads(profiles.read_bytes())
    registry.update(
        {role: {"keyring": str(path)} for role, path in replacement.items()}
    )
    # Use successor-only keyrings and a fresh physical inventory. The snapshot
    # must still veto its own key retirement independently of WAL rotation.
    inventory = quepaxa_inventory.collect(
        cluster.catalog_incarnation,
        [node],
        shards,
        [(str(node), replica, root_id, "WAL", "DATA", "PRIMARY")],
    )
    base = plan.with_suffix(".inventory.json")
    base.write_text(json.dumps(inventory))
    after = plan.with_suffix(".profiles.json")
    after.write_text(json.dumps(registry))
    packages = {r["ref"] for r in inventory["copies"] if "quepaxa_generation" in r}
    assert packages
    for retiring, local_status, fleet_status in (
        (["DATA_SNAPSHOT"], 1, 1),
        (["WAL", "DATA"], 0, 2),
    ):
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
                base,
                "--antfly",
                cluster.cli_binary,
                "--keyring-profiles",
                after,
                "--require-key-descriptors",
                "--directory-envelope-root",
                replica,
                *(arg for key in retiring for arg in ("--retiring-key", key)),
            ],
            env=cluster.process_env,
            capture_output=True,
            timeout=120,
        )
        assert result.returncode == local_status, (retiring, result.stderr[:256])
        report = json.loads(result.stdout)
        assert {
            r["ref"] for r in report["copies"] if r["status"] == "requires_key"
        } == (packages if local_status else set())
        _check_voter_fleet(
            base, [replica], report, retiring, fleet_status, rotation_pins=[pin]
        )
    return envelopes


def _audit_frozen_rotation_copy(cluster, replica, groups, ring, retained, held):
    from test_encrypted_volume_recovery import keyring

    with tempfile.TemporaryDirectory(dir=replica.parent) as work:
        copy = shutil.copytree(replica, Path(work) / replica.name)
        successor = keyring(Path(work) / "next.json", "next")
        history_ring = ring
        retiring = ["PRIMARY"]
        # Give one independent journal on this disposable fixture an
        # earlier wrapping key. Never change the source or sealed images.
        journal = next(
            (name for name in held if name.endswith("/change_journal")), None
        )
        if journal:
            earlier = {"id": "prior-journal", "key": secrets.token_hex(32)}
            old_ring = Path(work) / "prior.json"
            old_ring.touch(mode=0o600)
            old_ring.write_text(json.dumps(dict(active=earlier["id"], keys=[earlier])))
            subprocess.run(
                [
                    cluster.cli_binary,
                    "storage",
                    "rewrap-directory-primary",
                    copy / journal,
                    retained[replica / journal],
                    ring,
                    old_ring,
                ],
                check=True,
                capture_output=True,
                timeout=60,
            )
            held[journal] = file_sha256(copy / journal / "directory.key").hex()
            history_ring = Path(work) / "history.json"
            history_ring.touch(mode=0o600)
            contents = json.loads(ring.read_bytes())
            contents["keys"].append(earlier)
            history_ring.write_text(json.dumps(contents))
            retiring.append(earlier["id"])
        _, invoke = _rewrap_stopped_groups(
            cluster,
            copy,
            groups,
            ring,
            successor,
            held=held,
            history_ring=history_ring,
        )
        rows = json.loads(
            invoke("--inventory-profile", "rotated", "--retained-profile", "history")
        )["copies"]
        assert {
            str(Path(row["path"]).parent.relative_to(copy)): row["sha256"]
            for row in rows
            if row["format"] == "directory_key" and row["recovery_profile"] == "history"
        } == held
        roots = [
            Path(row["path"]).parent
            for row in rows
            if row["format"] == "directory_key"
            and Path(row["path"]).parent.name != "change_journal"
            and not Path(row["path"]).parent.name.startswith("frozen-archive-")
        ]
        rotated, audit = _audit_rotated_copies(
            cluster,
            rows,
            roots,
            successor,
            "PRIMARY",
            history=history_ring,
            additional_keys=retiring[1:],
        )
        # A stopped copy proves the remaining dependency but cannot
        # supply live cold recovery evidence for predecessor retirement.
        assert {
            row["wrapping_key_id"]
            for row in audit["copies"]
            if row["status"] == "requires_key"
        } == set(retiring)
        _check_voter_fleet(rotated, roots, audit, retiring, 2, rotated=True)


def _rotate_frozen_voter(cluster, replica, groups, ring, held, node):
    from test_encrypted_volume_recovery import keyring

    # The real stopped voter retains all frozen envelopes. Its new
    # active key must open the live stores without any historical key.
    assert held and all(proc.poll() is not None for proc in cluster.data_procs)
    successor = keyring(replica.parent / f"next-{node}.json", f"next-{node}")
    completed, _ = _rewrap_stopped_groups(
        cluster,
        replica,
        groups,
        ring,
        successor,
        held=held,
        history_ring=ring,
    )
    restart = replica.parent / f"restart-{node}.json"
    restart.touch(mode=0o600, exist_ok=False)
    contents = json.loads(successor.read_bytes())
    contents["keys"].extend(json.loads(ring.read_bytes())["keys"])
    restart.write_text(json.dumps(contents))
    cluster.voter_primary_keyrings[node] = restart
    return {
        replica / name / "directory.key": row["sha256"]
        for name, row in completed.items()
    }


def _session_directory(replica, identity):
    assert identity.startswith(b"AFROOTI1") and len(identity) == 32
    return (
        replica / "api-transaction-sessions",
        f"antfly/data-sessions/v1/{identity[12:28].hex()}",
    )


def _data_apply_directories(replica, groups, identity):
    scope = f"antfly/data-raft/apply/v1/{identity[12:28].hex()}"
    yield replica / "data-apply-store", f"{scope}/root"
    for group in groups:
        yield replica / "data-apply-groups" / f"group-{group}", f"{scope}/group-{group}"


def _raft_wal_directories(replica, node, groups, identity):
    scope = f"antfly/data-raft/wal/v1/{identity[12:28].hex()}"
    for group in groups:
        voter = replica / f"group-{group}" / f"node-{node}"
        yield voter / "raft-log" / "state-wal", f"{scope}/{group}/{node}"


def _raft_directory_inventory(replica, node, groups, identity):
    """Enumerate the complete set of per-role directory keys for a Raft replica."""
    assert identity.startswith(b"AFROOTI1") and len(identity) == 32
    yield "DATA", _data_apply_directories(replica, groups, identity)
    yield "WAL", _raft_wal_directories(replica, node, groups, identity)
    yield (
        "PRIMARY",
        [
            _session_directory(replica, identity),
            *(
                store
                for group in groups
                for store in _table_directory_stores(replica, group, identity, "raft")
            ),
        ],
    )


def _verify_directory_key(
    binary, root, owner, keyring, expected_id="journal", *, require_unavailable=False
):
    verified = subprocess.run(
        [
            binary,
            "storage",
            "verify-directory-key",
            root / "directory.key",
            owner,
            keyring,
        ],
        capture_output=True,
        timeout=10,
    )
    if expected_id is None:
        assert verified.returncode > 0, verified.stderr.decode(errors="replace")
        if require_unavailable:
            assert verified.returncode == 1 and not verified.stdout, verified.stderr
            message = verified.stderr.rstrip().splitlines()[-1]
            assert message.startswith(b"antfly storage: ") and message.endswith(
                b" (error.Unavailable)"
            ), message
        return None
    assert verified.returncode == 0, verified.stderr.decode(errors="replace")
    report = json.loads(verified.stdout)
    assert report["wrapping_key_id"] == expected_id
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.key_dependency import EnvelopeDependency

    EnvelopeDependency.directory_receipt(report, owner=owner, path=root)
    return report


def _file_location(path: str | Path) -> str:
    """Return a canonical file URI accepted by no-symlink backup traversal."""
    return Path(path).resolve().as_uri()


def _wait_for_constraints_enforced(
    session: requests.Session,
    api_url: str,
    table_name: str,
    *,
    timeout_s: float = 90.0,
) -> bool:
    """Observe setup readiness within one budget, including timed-out reads."""
    deadline = time.monotonic() + timeout_s
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            response = session.get(
                f"{api_url}/tables/{table_name}/constraints/status",
                timeout=min(5.0, remaining),
            )
        except requests.Timeout:
            # A slow metadata read must consume the existing readiness budget,
            # not abort it at the first five-second request timeout.
            pass
        else:
            if response.status_code == 200:
                if response.json().get("state") == "enforced":
                    return time.monotonic() <= deadline
            else:
                assert response.status_code in (404, 409, 503, 504), response.text
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(1.0, remaining))
    return False


def test_routed_document_reads_preserve_budget_on_every_gateway(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "routed_read_clock"
    expected = {"value": 42}
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 3})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()
        _seed_cluster_docs_when_writable(cluster, session, table, {"0:clock": expected})
        # Include the coordinator's own route and both forwarded routes.
        # Internal route fencing establishes a finite executor-clock deadline,
        # even when the public caller did not supply an explicit timeout.
        for api_url in cluster.data_api_urls:
            actual = wait_until(
                lambda api_url=api_url: _lookup_doc_from_url(
                    session, api_url, table, "0:clock"
                ),
                timeout_s=15,
                interval_s=0.1,
            )
            assert actual == expected, cluster.debug_logs()


def _store_root_proof(binary, volume, node_id, incarnation):
    proof = subprocess.run(
        [
            binary,
            "internal",
            "store-root",
            "proof",
            "--replica-root-dir",
            str(volume / f"data-{node_id}-replicas"),
            "--metadata-incarnation",
            incarnation,
            "--node-id",
            str(node_id),
            "--store-id",
            str(node_id),
        ],
        check=True,
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
    )
    return json.loads(proof.stdout)


def _enroll_scaling_roots(cluster):
    incarnation = cluster.metadata_snapshot()["status"]["metadata_incarnation"]

    def current_url(remaining):
        observations = []
        for url in cluster.metadata_urls:
            response = requests.get(
                f"{url}/metadata/v1/status",
                timeout=min(1, remaining / len(cluster.metadata_urls)),
            )
            response.raise_for_status()
            observations.append(response.json())
        leader = metadata_quorum_leader_id(
            observations, cluster_size=len(cluster.metadata_urls)
        )
        if leader is not None:
            return antfly_public_api_url(
                cluster.metadata_urls[leader - 1], root=ANTFLY_PUBLIC_API_ROOT
            )

    for node in cluster.data_nodes:
        proof = _store_root_proof(cluster.binary, cluster.root, node["id"], incarnation)
        _enroll_store_root_once(requests, None, proof, resolve_api_url=current_url)


def _enroll_store_root_once(
    client, api_url, proof, *, timeout_s=30.0, resolve_api_url=None
):
    """Retry proven non-application and confirm the exact identity through status."""
    identity = proof["identity"]
    started = time.monotonic()
    deadline = started + timeout_s
    history = []

    def record(phase, target, result):
        # A final status timeout must not obscure the admission response.
        # Do not include the enrollment proof, credentials or response body.
        if isinstance(result, requests.Response):
            outcome = result.headers.get("X-Antfly-Raft-Mutation-Outcome")
            label = f"{result.status_code}/{outcome}" if outcome else result.status_code
        else:
            label = type(result).__name__
        elapsed = time.monotonic() - started
        history.append(f"{elapsed:.2f}s {phase}@{urlsplit(target).port}={label}")

    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def current_url(remaining):
        if resolve_api_url is None:
            return api_url
        try:
            return resolve_api_url(remaining)
        except (requests.Timeout, requests.ConnectionError):
            return None

    # A missing or ambiguous reply switches to observation. Only the
    # authority's explicit non-application outcome permits another POST.
    not_applied = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if not_applied is not None:
                raise AssertionError(
                    f"store-root enrollment was not applied: {not_applied.text}"
                )
            raise AssertionError("store-root enrollment route unavailable")
        target = current_url(remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            continue
        if target is None:
            time.sleep(min(0.1, remaining))
            continue
        try:
            response = client.post(
                f"{target}/store-roots/enroll",
                json=proof,
                auth=auth,
                timeout=min(5.0, remaining),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            record("enroll", target, error)
            response = None
            break
        record("enroll", target, response)
        if (
            response.status_code != 503
            or response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            != "not-applied-v1"
        ):
            break
        not_applied = response
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    if response is not None:
        if response.ok:
            assert response.json() == identity, response.text
            assert time.monotonic() <= deadline, (
                "store-root enrollment response exceeded deadline"
            )
        else:
            try:
                failure = response.json()
            except ValueError:
                failure = response.text.strip()
            uncertain = (
                failure == "MetadataMutationOutcomeUnknown"
                if isinstance(failure, str)
                else isinstance(failure, dict)
                and any(
                    failure.get(key) == "MetadataMutationOutcomeUnknown"
                    for key in ("code", "error")
                )
            )
            if response.status_code != 503 or not uncertain:
                _check_response(response)
    while (remaining := deadline - time.monotonic()) > 0:
        target = current_url(remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if target is None:
            time.sleep(min(0.1, remaining))
            continue
        try:
            status = client.post(
                f"{target}/store-roots/enrollment-status",
                json=identity,
                auth=auth,
                timeout=min(5.0, remaining),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            record("status", target, error)
        else:
            record("status", target, status)
            if status.ok:
                assert status.json() == identity, status.text
                assert time.monotonic() <= deadline, (
                    "store-root enrollment observation exceeded deadline"
                )
                return
            # A conflicting identity or authorization error is permanent.
            assert status.status_code in (404, 503, 504), history
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise AssertionError(
        f"store-root enrollment was not confirmed for node={identity.get('node_id')}: "
        + ", ".join(history)
    )


def _backup_entry_public_name(entry: dict) -> str:
    target = entry.get("catalog_target")
    return target["table"] if target is not None else entry["name"]


def _wait_for_terminal_restore_job(
    backup_api, response: requests.Response, *, timeout_s: float = 30.0
) -> dict:
    assert response.status_code == 202
    accepted = response.json()
    job_id = accepted["job_id"]

    # Poll only the accepted ID. A temporarily unavailable metadata read
    # never authorizes submitting the restore mutation again.
    deadline = time.monotonic() + timeout_s
    delay = float(response.headers.get("Retry-After", "0"))
    last = "accepted"
    while time.monotonic() < deadline:
        time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
        if time.monotonic() >= deadline:
            break
        try:
            job = backup_api.get(f"/restore/jobs/{job_id}")
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 503:
                raise
            last = "HTTP 503"
            delay = max(0.1, float(exc.response.headers.get("Retry-After", "1")))
            continue
        last = job["phase"]
        if last in {"succeeded", "failed", "cancelled"}:
            return job
        delay = 0.1
    raise AssertionError(f"restore job {job_id} did not finish, last status {last}")


def test_restore_job_poll_retries_only_unavailable_reads(monkeypatch):
    accepted = requests.Response()
    accepted.status_code = 202
    accepted._content = b'{"job_id":"42"}'
    accepted.headers["Retry-After"] = "1"
    delays = []
    monkeypatch.setattr(time, "sleep", delays.append)

    class Jobs:
        def __init__(self, status):
            self.status = status
            self.calls = 0

        def get(self, path):
            assert path == "/restore/jobs/42"
            self.calls += 1
            if self.calls == 1:
                response = requests.Response()
                response.status_code = self.status
                response.headers["Retry-After"] = "2"
                response.raise_for_status()
            return {"phase": "succeeded"}

    jobs = Jobs(503)
    assert _wait_for_terminal_restore_job(jobs, accepted)["phase"] == "succeeded"
    assert delays == [1, 2]
    jobs = Jobs(500)
    with pytest.raises(requests.HTTPError):
        _wait_for_terminal_restore_job(jobs, accepted)
    assert jobs.calls == 1


def _lookup_doc(stateful_api, table_name: str, key: str) -> dict | None:
    try:
        return stateful_api.lookup_key(table_name, key)
    except requests.HTTPError:
        return None


def _lookup_doc_from_url(
    session: requests.Session,
    api_url: str,
    table_name: str,
    key: str,
    *,
    timeout_s=10.0,
    consistency: str | None = None,
) -> dict | None:
    try:
        response = session.get(
            f"{api_url}/tables/{table_name}/documents/{quote(key, safe='')}",
            params={"consistency": consistency} if consistency is not None else None,
            timeout=timeout_s,
        )
        if response.status_code >= 400:
            return None
        payload = response.json()
        return payload if isinstance(payload, dict) else None
    except (requests.RequestException, ValueError):
        return None


def _lookup_docs(
    stateful_api, table_names: tuple[str, ...], key: str
) -> dict[str, dict] | None:
    docs: dict[str, dict] = {}
    for table_name in table_names:
        doc = _lookup_doc(stateful_api, table_name, key)
        if doc is None:
            return None
        docs[table_name] = doc
    return docs


def _wait_until_absent(
    stateful_api, table_name: str, key: str, *, timeout_s: float, interval_s: float
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _lookup_doc(stateful_api, table_name, key) is None:
            return
        time.sleep(interval_s)
    raise AssertionError(f"{table_name}:{key} remained visible after delete")


def _lookup_table(stateful_api, table_name: str) -> dict | None:
    try:
        return stateful_api.get_table(table_name)
    except requests.HTTPError:
        return None


def _wait_until_table_absent(
    stateful_api, table_name: str, *, timeout_s: float, interval_s: float
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _lookup_table(stateful_api, table_name) is None:
            return
        time.sleep(interval_s)
    raise AssertionError(f"{table_name} remained visible after delete")


def _top_hit(
    stateful_api, table_name: str, query: str, expected_id: str
) -> dict | None:
    try:
        result = stateful_api.query_table(
            table_name,
            {
                "full_text_search": {
                    "match": {
                        "field": "content",
                        "text": query,
                    },
                },
                "limit": 5,
            },
        )
    except requests.HTTPError:
        return None

    responses = result.get("responses", [])
    if not responses:
        return None
    hits = responses[0].get("hits", {}).get("hits", [])
    if not hits:
        return None
    for hit in hits:
        if hit.get("_id") == expected_id:
            return result
    return None


def _source_id(hit):
    # Chunk hits have their own artifact IDs. Ranking is checked against
    # the source document, including for explicit vector queries offline.
    return hit.get("hierarchy", {}).get("parent_doc_key") or hit["_id"]


def _semantic_top_hit(
    stateful_api, table_name: str, query: str, index_name: str, expected_id: str
) -> dict | None:
    try:
        result = stateful_api.query_table(
            table_name,
            {
                "semantic_search": query,
                "indexes": [index_name],
                "hierarchy": {"group_by": {"level": "source"}},
                "fields": [],
                "limit": 5,
            },
        )
    except requests.HTTPError:
        return None

    responses = result.get("responses", [])
    if not responses:
        return None
    hits = responses[0].get("hits", {}).get("hits", [])
    if not hits:
        return None
    for hit in hits:
        if _source_id(hit) == expected_id:
            return result
    return None


def _dense_top_hit(
    stateful_api,
    table_name: str,
    vector: list[float],
    index_name: str,
    expected_id: str,
) -> dict | None:
    try:
        result = stateful_api.query_table(
            table_name,
            {
                "embeddings": {index_name: vector},
                "indexes": [index_name],
                "hierarchy": {"group_by": {"level": "source"}},
                "fields": [],
                "limit": 5,
            },
        )
    except requests.HTTPError:
        return None
    responses = result.get("responses", [])
    if not responses:
        return None
    hits = responses[0].get("hits", {}).get("hits", [])
    return result if any(_source_id(hit) == expected_id for hit in hits) else None


def _chunked_doc(
    stateful_api, table_name: str, key: str, chunk_field: str
) -> list[dict] | None:
    scan = stateful_api.scan_keys(
        table_name,
        {
            "from": key,
            "to": f"{key};",
            "inclusive_from": True,
            "fields": ["title", "_chunks"],
        },
    )
    if len(scan) != 1:
        return None
    chunks = scan[0].get("_chunks", {}).get(chunk_field)
    return scan if chunks else None


def _write_single_doc(
    stateful_api, table_name: str, key: str, *, title: str, content: str
) -> None:
    batch = stateful_api.batch_write(
        table_name,
        inserts={
            key: {
                "title": title,
                "content": content,
            }
        },
        sync_level="full_text",
    )
    assert batch["inserted"] == 1


def _integration_enabled(env_name: str) -> bool:
    value = os.environ.get(env_name, "")
    return value != "" and value not in {"0", "false", "False"}


def _remote_backup_location(backend: str) -> str:
    if backend == "s3":
        enable_env = "OBJECTSTORE_S3_INTEGRATION"
        bucket_env = "OBJECTSTORE_S3_TEST_BUCKET"
        scheme = "s3"
    elif backend == "gs":
        enable_env = "OBJECTSTORE_GCS_INTEGRATION"
        bucket_env = "OBJECTSTORE_GCS_TEST_BUCKET"
        scheme = "gs"
    else:
        raise AssertionError(f"unsupported backend: {backend}")

    if not _integration_enabled(enable_env):
        pytest.skip(f"set {enable_env}=1 to enable {scheme} backup integration tests")

    bucket = os.environ.get(bucket_env)
    if not bucket:
        pytest.skip(f"missing env {bucket_env}")

    prefix = f"antfly-backup-e2e/{scheme}/{time.time_ns()}"
    return f"{scheme}://{bucket}/{prefix}"


def _create_native_archive(cluster, session, payload):
    # The decoder gate rejects preparation before publication and releases
    # the reservation. Never replay a timeout or an ambiguous write.
    deadline = time.monotonic() + 30
    while True:
        response = session.post(
            f"{cluster.backup_url(timeout_s=30)}/backup", json=payload, timeout=60
        )
        if (
            response.status_code != 503
            or response.json().get("code") != "backup_decoder_unavailable"
            or time.monotonic() >= deadline
        ):
            try:
                return _check_response(response)
            except AssertionError as exc:
                # Extract only the last phase and error class on each voter.
                for log in (*cluster.metadata_log_paths, *cluster.data_log_paths):
                    last = None
                    with log.open(errors="replace") as lines:
                        for line in lines:
                            if match := re.search(
                                r"backup failed phase=\w+ class=\w+", line
                            ):
                                last = match.group()
                    if last:
                        exc.add_note(f"{log.name}: {last}")
                raise
        time.sleep(0.5)


def _check_response(response: requests.Response) -> dict:
    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        raise AssertionError(
            f"{response.request.method} {response.url} failed: {response.text}"
        ) from exc
    payload = response.json()
    assert isinstance(payload, dict)
    return payload


def _wait_for_relational_index_publication(
    session: requests.Session,
    base: str,
    table: str,
    index: str,
    columns: tuple[str, ...],
    receipt: dict,
    *,
    cluster=None,
    qualified: bool = True,
) -> bool:
    token = receipt["index_publication_token"]
    scope = "/databases/default/namespaces/public" if qualified else ""
    status_url = f"{base}{scope}/tables/{table}/indexes/{index}/publication"
    last_status = None

    def published():
        nonlocal last_status
        if cluster is not None:
            cluster.assert_processes_alive()
        try:
            response = session.get(
                status_url,
                headers={"X-Antfly-Index-Publication-Token": token},
                timeout=5,
            )
        except requests.Timeout:
            return False
        if response.status_code in (503, 504):
            return False
        last_status = _check_response(response)
        assert last_status["index_name"] == index
        assert last_status["table_id"] == receipt["table_id"]
        assert last_status["state"] not in ("failed", "canceled"), last_status
        return (
            last_status["state"] == "published"
            and not last_status["replication_pending"]
        )

    if not wait_until(published, timeout_s=90):
        status = {
            key: value
            for key, value in (last_status or {}).items()
            if key != "publication_token"
        }
        logs = cluster.debug_logs() if cluster is not None else ""
        pytest.fail(f"index publication stalled: {json.dumps(status)}\n{logs}")
    schema = _check_response(session.get(f"{base}/tables/{table}", timeout=5))["schema"]
    (definition,) = (
        entry
        for entry in (schema.get("relational_indexes") or [])
        if entry["name"] == index
    )
    assert tuple(key["column"] for key in definition["keys"]) == columns
    return True


def _assert_catalog_tablespace(cluster, session, table, expected, deadline):
    # Public table reads expose shards but omit the tablespace binding.
    # Resolve both identities at one linearizable metadata cut. A same-name
    # replacement must never prove an ambiguous create.
    for origin in cluster.metadata_admin_urls:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            response = session.post(
                origin + "/internal/v1/system-catalog",
                json={"snapshot": {}},
                headers={
                    **internal_service_headers(),
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "4000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "1",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=min(5, remaining),
            )
        except (requests.Timeout, requests.ConnectionError):
            continue
        if response.status_code in (409, 503, 504):
            continue
        resources = _check_response(response)["resources"]
        (record,) = [
            r
            for r in resources
            if r["kind"] == "table" and int(r["id"]) == int(table["table_id"])
        ]
        (space,) = [
            r
            for r in resources
            if r["kind"] == "tablespace" and r["id"] == record["tablespace_id"]
        ]
        assert record["name"] == table["name"]
        assert space["name"] == expected, "observed table placement mismatch"
        return
    raise AssertionError("no catalog voter confirmed the table placement")


def _create_cluster_table_when_admitted(
    cluster,
    session: requests.Session,
    table_name: str,
    definition: dict,
    *,
    timeout_s=30.0,
    namespace_path="",
    offline_metadata: int | None = None,
) -> dict:
    # Leader observations do not reserve mutation authority. Replay only an
    # explicit pre-admission rejection; an unknown outcome may have committed.
    deadline = time.monotonic() + timeout_s
    assert_survivors = cluster.assert_processes_alive
    if offline_metadata is not None:
        assert_survivors = partial(assert_survivors, offline_metadata=offline_metadata)
    attempts = 0
    last_response: requests.Response | None = None
    last_observation: requests.Response | None = None
    table_url = f"{cluster.data_api_urls[0]}{namespace_path}/tables/{table_name}"

    def remember_table(table: dict) -> dict:
        if "tablespace_name" in definition:
            _assert_catalog_tablespace(
                cluster, session, table, definition["tablespace_name"], deadline
            )
        if attempts > 1:
            print(f"backup table create admitted after {attempts} attempts")
        if not namespace_path and hasattr(cluster, "table_ids"):
            cluster.table_ids[table_name] = int(table["table_id"])
        return table

    def canonical_schema(value):
        # Only backend-managed generation and documented omitted defaults are
        # normalized. Do not use a subset match: an unexpected FK, default,
        # generated expression, or document property changes the contract.
        # tables.zig installs this dynamic document schema when create omits
        # schema. Omission is not equivalent to an arbitrary empty schema.
        result = (
            dict(value)
            if value is not None
            else {
                "default_type": "doc",
                "document_schemas": {
                    "doc": {
                        "schema": {
                            "type": "object",
                            "additionalProperties": True,
                            "x-antfly-dynamic-indexing": {"mode": "infer_types"},
                        }
                    },
                },
            }
        )
        result.pop("version", None)
        mode = result.setdefault("storage_mode", "document")
        result.setdefault("enforce_types", mode == "relational")
        for field in (
            "column_defaults",
            "generated_columns",
            "checks",
            "unique_constraints",
            "foreign_keys",
            "relational_indexes",
            "dynamic_templates",
            "index_sort",
        ):
            if result.get(field) is None:
                result[field] = []
        result.setdefault("default_type", "")
        result.setdefault("document_schemas", {})
        result.setdefault("ttl", None)
        result.setdefault("ttl_field", "_timestamp")
        result.setdefault("ttl_duration_ns", 0)
        return result

    def canonical_indexes(indexes):
        assert isinstance(indexes, dict), "observed table indexes mismatch"
        normalized = {}
        for name, index in indexes.items():
            assert isinstance(index, dict) and index.get("name", name) == name, (
                "observed table index name mismatch"
            )
            normalized[name] = {**index, "name": name}
        # Compare the whole configuration, including the external flag and
        # nested algorithm options. JSON keeps true distinct from integer 1.
        return json.dumps(normalized, sort_keys=True, allow_nan=False)

    def verify_observed_definition(table):
        # An uncertain create requires a complete match against the options
        # this fixture can observe in the public table definition.
        assert set(definition) <= {
            "num_shards",
            "description",
            "schema",
            "tablespace_name",
            "indexes",
        }, "cannot reconcile unknown table create with unsupported definition fields"
        assert table.get("name") == table_name, "observed table name mismatch"
        if "num_shards" in definition:
            assert (
                isinstance(table.get("shards"), dict)
                and len(table["shards"]) == definition["num_shards"]
            ), "observed table shard count mismatch"
        if "indexes" in definition or "indexes" in table:
            requested = definition.get("indexes", {})
            observed = table.get("indexes")
            # Only the built-in text index may be added implicitly.
            if (
                isinstance(observed, dict)
                and "full_text_index_v0" in observed
                and "full_text_index_v0" not in requested
            ):
                requested = {**requested, "full_text_index_v0": {"type": "full_text"}}
            assert canonical_indexes(observed) == canonical_indexes(requested), (
                "observed table indexes mismatch"
            )
        assert (table.get("description") or "") == definition.get("description", ""), (
            "observed table description mismatch"
        )
        assert canonical_schema(table.get("schema")) == canonical_schema(
            definition.get("schema")
        ), "observed table schema mismatch"

    def observe_table():
        nonlocal last_observation
        assert_survivors()
        remaining = deadline - time.monotonic()
        assert remaining > 0, "table create observation deadline exceeded"
        last_observation = session.get(table_url, timeout=remaining)
        assert_survivors()
        return last_observation

    def await_observed_create(*, verify_definition, expected_table_id=None):
        while True:
            try:
                observed = observe_table()
            except (requests.Timeout, requests.ConnectionError):
                observed = None
            if observed is not None:
                if observed.status_code == 200:
                    table = _check_response(observed)
                    if verify_definition:
                        verify_observed_definition(table)
                    assert table.get("name") == table_name, (
                        "observed table name mismatch"
                    )
                    if expected_table_id is not None:
                        assert int(table["table_id"]) == expected_table_id, (
                            "observed table does not match the reserved publication"
                        )
                    return remember_table(table)
                if observed.status_code not in (404, 503):
                    _check_response(observed)
                    raise AssertionError("unexpected table create observation")
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))

    try:
        # Test-owned names must be absent before this mutation. An existing
        # matching table is not evidence that our uncertain create succeeded.
        # This helper requires exclusive fixture ownership of its unique name.
        while True:
            existing = observe_table()
            if existing.status_code == 404:
                break
            assert existing.status_code != 200, "table already exists before create"
            if existing.status_code != 503:
                _check_response(existing)
                raise AssertionError("unexpected table absence observation")
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
        while True:
            assert_survivors()
            remaining = deadline - time.monotonic()
            assert remaining > 0, "table create admission deadline exceeded"
            attempts += 1
            last_response = session.post(
                table_url,
                json=definition,
                timeout=remaining,
            )
            assert_survivors()
            outcome = last_response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            unknown = (
                last_response.status_code == 409
                and outcome == "unknown-v1"
                and last_response.headers.get(
                    "X-Antfly-Metadata-Mutation-Not-Admitted", ""
                ).lower()
                != "true"
            )
            committed_statuses = {
                "committed-visibility-pending-v1": "committed_visibility_pending",
                "committed-repair-required-v1": "committed_repair_required",
            }
            committed = (
                last_response.status_code == 202 and outcome in committed_statuses
            )
            if committed:
                receipt = _check_response(last_response)
                assert receipt.get("status") == committed_statuses[outcome], (
                    f"table create cannot be reconciled from this receipt: {receipt}"
                )
            if unknown or committed:
                # A durable proposal may have committed. Never send another
                # POST, even when visibility is delayed or reads are shed.
                return await_observed_create(verify_definition=True)
            if last_response.status_code == 202:
                result = _check_response(last_response)
                if (
                    result.get("code") == "fk_initial_create_publication"
                    and result.get("state") == "pending"
                ):
                    return await_observed_create(
                        verify_definition=False,
                        expected_table_id=int(result["table_id"]),
                    )
                if result.get("status") in (
                    "committed_visibility_pending",
                    "committed_repair_required",
                ):
                    return await_observed_create(verify_definition=False)
                raise AssertionError(f"unexpected table create outcome: {result}")
            retryable = False
            if (
                last_response.status_code == 503
                and last_response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                == "not-applied-v1"
            ):
                retryable = True
            elif (
                last_response.status_code == 503
                and last_response.headers.get(
                    "X-Antfly-Metadata-Mutation-Not-Admitted", ""
                ).lower()
                == "true"
                and last_response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                in (None, "not-proposed-v1")
            ):
                try:
                    payload = last_response.json()
                except ValueError:
                    payload = None
                retryable = (
                    isinstance(payload, dict)
                    and payload.get("code") == "metadata_leader_unavailable"
                    and payload.get("retryable") is True
                ) or last_response.text.strip() in {
                    "metadata cluster upgrade in progress; retry later",
                    "catalog index names are being published; retry later",
                    "metadata mutation deadline exceeded before admission; retry later",
                }
            if not retryable:
                result = _check_response(last_response)
                return remember_table(result)
            # This response advertises Retry-After: 1. Keep backoff and every
            # subsequent request within the original create request budget.
            time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    except (AssertionError, requests.RequestException) as exc:
        raise AssertionError(
            f"backup table create failed after {attempts} attempts: {exc}; "
            f"last_status={last_response.status_code if last_response is not None else None}; "
            f"last_headers={dict(last_response.headers) if last_response is not None else None}; "
            f"last_response={last_response.text if last_response is not None else None}\n"
            f"last_observation_status={last_observation.status_code if last_observation is not None else None}; "
            f"last_observation={last_observation.text if last_observation is not None else None}\n"
            f"{cluster.debug_logs()}"
        ) from exc


def _seed_cluster_docs_when_writable(
    cluster,
    session: requests.Session,
    table_name: str,
    docs: dict,
    *,
    timeout_s=30.0,
    sync_level="write",
    api_url: str | None = None,
) -> dict | None:
    return _batch_cluster_docs_when_writable(
        cluster,
        session,
        table_name,
        inserts=docs,
        timeout_s=timeout_s,
        sync_level=sync_level,
        api_url=api_url,
    )


def _constraint_probe_outcome(response, expected_error):
    reasons = {
        "UniqueConstraintViolation": "unique_constraint_violation",
        "ForeignKeyParentMissing": "foreign_key_parent_missing",
        "ForeignKeyReferenced": "foreign_key_referenced",
    }
    reason = reasons[expected_error]
    text = response.text.strip()
    try:
        payload = response.json()
    except ValueError:
        payload = None
    if response.status_code == 409:
        if text == expected_error:
            return True
        if isinstance(payload, dict):
            # Unknown/committed outcomes never become successful constraint
            # evidence, even if an incidental message names the constraint.
            if payload.get("code") not in (None, reason) or payload.get(
                "status"
            ) not in (None, "aborted", "conflict"):
                raise AssertionError(f"uncertain constraint probe: {text}")
            if payload.get("error") == expected_error:
                return True
            conflict = payload.get("conflict")
            if isinstance(conflict, dict) and payload.get("status") in (
                "aborted",
                "conflict",
            ):
                if (
                    conflict.get("reason") == reason
                    and conflict.get("retryable") is False
                ):
                    return True
                if (
                    payload.get("status") == "aborted"
                    and conflict.get("reason") is None
                    and conflict.get("retryable") is True
                    and conflict.get("kind")
                    in (
                        "transaction_conflict",
                        "optimistic_conflict",
                        "participant_unavailable",
                    )
                ):
                    return False
        if text == "batch transaction conflicted":
            return False
    if response.status_code == 503 and text == "write unavailable":
        return False
    if _precommit_batch_retry_delay(response) is not None:
        return False
    raise AssertionError(
        f"expected {expected_error}, got {response.status_code}: {text}"
    )


def _assert_constraint_rejected(
    cluster,
    session,
    table,
    inserts,
    expected_error,
    *,
    timeout_s=90.0,
    offline_data=(),
):
    deadline = time.monotonic() + timeout_s
    observations = []
    api_url = next(
        url
        for index, url in enumerate(cluster.data_api_urls)
        if index not in offline_data
    )

    try:
        while True:
            cluster.assert_processes_alive(offline_data=offline_data)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            # A lost response might conceal a committed invalid write. Only
            # the explicit non-commit responses below authorize another probe.
            try:
                response = session.post(
                    f"{api_url}/tables/{table}/batch",
                    json={"inserts": inserts},
                    timeout=min(20.0, remaining),
                )
            except requests.RequestException as exc:
                raise AssertionError(
                    f"constraint probe transport failed: {exc}"
                ) from exc
            observations.append(f"{response.status_code}: {response.text[:1024]}")
            del observations[:-8]
            if _constraint_probe_outcome(response, expected_error):
                return
            delay = _precommit_batch_retry_delay(response)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.5 if delay is None else delay, remaining))
        raise AssertionError(f"constraint did not return {expected_error}")
    except (AssertionError, requests.RequestException) as exc:
        raise AssertionError(
            f"constraint probe failed: {exc}; observations={observations}\n"
            f"{cluster.debug_logs()}"
        ) from exc


def _assert_unique_claims_rejected(cluster, table, rows):
    """Check every claim independently, with bounded transport ownership."""

    def probe(ordinal, row):
        # A shared candidate row would add unrelated intent contention. A
        # separate session also avoids sharing requests' mutable pool state.
        with requests.Session() as session:
            session.headers["Connection"] = "close"
            _assert_constraint_rejected(
                cluster,
                session,
                table,
                {f"8:duplicate:{ordinal}": {"id": row["id"]}},
                "UniqueConstraintViolation",
            )

    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(probe, ordinal, row) for ordinal, row in enumerate(rows)
        ]
        # Join every worker before the caller starts the next mutation. A
        # failed probe propagates; combining claims in one rejected batch
        # would allow a different surviving claim to hide a missing one.
        for future in futures:
            future.result()


@pytest.mark.parametrize("fail", [False, True])
def test_unique_claim_probes_are_independent_bounded_and_joined(monkeypatch, fail):
    cluster = object()
    lock = threading.Lock()
    barrier = threading.Barrier(3)
    sessions = []
    observed = []
    active = 0
    peak = 0

    class Session:
        def __init__(self):
            self.headers = {}
            self.closed = False
            self.used = False
            with lock:
                sessions.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.closed = True

    def rejected(owner, session, table, inserts, expected):
        nonlocal active, peak
        assert owner is cluster and table == "parents"
        assert expected == "UniqueConstraintViolation"
        assert session.headers == {"Connection": "close"}
        assert not session.closed and not session.used
        session.used = True
        key, row = next(iter(inserts.items()))
        with lock:
            observed.append((key, row["id"]))
            active += 1
            peak = max(peak, active)
        try:
            if row["id"] < 3:
                # A serial implementation cannot satisfy this barrier. Keep
                # the watchdog finite so regressions fail without hanging.
                barrier.wait(timeout=3)
            if fail and row["id"] == 1:
                raise AssertionError("claim probe failed")
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(requests, "Session", Session)
    monkeypatch.setattr(sys.modules[__name__], "_assert_constraint_rejected", rejected)
    rows = [{"id": value} for value in range(36)]
    if fail:
        with pytest.raises(AssertionError, match="claim probe failed"):
            _assert_unique_claims_rejected(cluster, "parents", rows)
    else:
        _assert_unique_claims_rejected(cluster, "parents", rows)
    assert peak == 3 and active == 0
    assert len(observed) == 36
    assert len({key for key, _ in observed}) == 36
    assert {value for _, value in observed} == set(range(36))
    assert all(session.closed and session.used for session in sessions)


def _precommit_batch_retry_delay(response) -> float | None:
    """Only the public API's definite non-commit responses allow replay."""
    if response.status_code != 503:
        return None
    try:
        payload = response.json()
    except ValueError:
        return None
    if (
        not isinstance(payload, dict)
        or not isinstance(payload.get("code"), str)
        or payload.get("code")
        not in {
            "transaction_precommit_read_unavailable",
            "transaction_precommit_aborted",
            "constraint_activation_pending",
        }
    ):
        return None
    if (
        payload.get("retryable") is not True
        or payload.get("transaction_id") is not None
    ):
        return None
    status = payload.get("status")
    if status is not None and not (
        payload["code"] == "transaction_precommit_aborted" and status == "aborted"
    ):
        return None
    delay_ms = payload.get("retry_after_ms", 1000)
    if type(delay_ms) is not int or delay_ms < 0:
        return None
    return max(0.1, delay_ms / 1000)


def _batch_cluster_docs_when_writable(
    cluster,
    session: requests.Session,
    table_name: str,
    *,
    inserts: dict | None = None,
    deletes: tuple[str, ...] = (),
    timeout_s=30.0,
    observation_timeout_s: float | None = None,
    sync_level="write",
    api_url: str | None = None,
    idempotency_key: str | None = None,
    offline_data: tuple[int, ...] = (),
    offline_metadata: int | None = None,
) -> dict | None:
    # Replication status is an observation, not a lease on the data leader or
    # its routing catalog. Mutate through the write API's admission contract.
    # Only explicit pre-commit rejection permits a fresh batch attempt. An
    # uncertain transaction is never replayed: observe every expected effect
    # before returning. Callers still verify cross-table cascades separately.
    docs = inserts or {}
    assert docs or deletes, "expected a nonempty batch"
    assert not docs.keys() & set(deletes), "ambiguous insert/delete expectation"
    mutation = {"sync_level": sync_level}
    if docs:
        mutation["inserts"] = docs
    if deletes:
        mutation["deletes"] = list(deletes)
    deadline = time.monotonic() + timeout_s
    last_response: requests.Response | None = None
    health_check: dict[str, int | tuple[int, ...]] = {}
    if offline_data:
        health_check["offline_data"] = offline_data
    if offline_metadata is not None:
        health_check["offline_metadata"] = offline_metadata
    base = (
        api_url
        if api_url is not None
        else next(
            url
            for index, url in enumerate(cluster.data_api_urls)
            if index not in offline_data
        )
    )

    def attempt() -> dict | Literal["outcome_unknown"] | None:
        nonlocal last_response
        cluster.assert_processes_alive(**health_check)
        try:
            last_response = session.post(
                f"{base}/tables/{table_name}/batch",
                headers={"Idempotency-Key": idempotency_key}
                if idempotency_key
                else None,
                json=mutation,
                timeout=max(0.001, deadline - time.monotonic()),
            )
        except requests.RequestException as exc:
            # A transport exception has no proven non-admission outcome.
            # In particular, adapters/hooks may raise HTTPError themselves;
            # do not let wait_until apply its broader read-only retry policy.
            raise AssertionError(f"batch transport failed: {exc}") from exc
        if (
            last_response.status_code == 503
            and last_response.text.strip() == "write unavailable"
        ) or (
            last_response.status_code == 409
            and last_response.text.strip() == "batch transaction conflicted"
        ):
            # Activation and leader/route convergence may abort a transaction
            # after admission. A reported abort is safe to retry; constraint
            # violations and unknown outcomes do not match either response.
            return None
        if (retry_delay := _precommit_batch_retry_delay(last_response)) is not None:
            time.sleep(min(retry_delay, max(0.0, deadline - time.monotonic())))
            return None
        if last_response.status_code == 500:
            try:
                payload = last_response.json()
            except ValueError:
                payload = None
            if payload == {"error": "Timeout", "message": "batch failed"}:
                # An unclassified server timeout offers no proof of a
                # pre-commit abort. Reconcile effects without another write.
                return {"code": "transaction_outcome_unknown"}
        if last_response.status_code == 409:
            if last_response.text.strip() == "write outcome unknown":
                return {"code": "transaction_outcome_unknown"}
            try:
                payload = last_response.json()
            except ValueError:
                payload = None
            if (
                isinstance(payload, dict)
                and payload.get("code") == "transaction_outcome_unknown"
                and payload.get("retryable") is False
            ):
                return "outcome_unknown"
        if idempotency_key:
            assert last_response.status_code == 201, last_response.text
        return _check_response(last_response)

    try:
        batch = wait_until(
            attempt,
            timeout_s=timeout_s,
            interval_s=0.1,
            ready_when=lambda result: result is not None,
        )
        assert batch is not None, f"table {table_name} did not become writable"
        if (
            batch == "outcome_unknown"
            or batch.get("code") == "transaction_outcome_unknown"
        ):
            # A slow admission may leave too little time for a full read-only
            # pass. A separate observation budget never permits another POST.
            observe_until = (
                deadline
                if observation_timeout_s is None
                else time.monotonic() + observation_timeout_s
            )
            passes = matched = 0

            def committed() -> bool:
                nonlocal passes, matched
                passes += 1
                matched = 0
                cluster.assert_processes_alive(**health_check)
                for key, expected in docs.items():
                    remaining = observe_until - time.monotonic()
                    if remaining <= 0:
                        return False
                    actual = _lookup_doc_from_url(
                        session,
                        base,
                        table_name,
                        key,
                        timeout_s=min(10.0, remaining),
                        consistency="read_index",
                    )
                    if actual != expected:
                        return False
                    matched += 1
                for key in deletes:
                    remaining = observe_until - time.monotonic()
                    if remaining <= 0:
                        return False
                    try:
                        response = session.get(
                            f"{base}/tables/{table_name}/documents/{quote(key, safe='')}",
                            params={"consistency": "read_index"},
                            timeout=min(10.0, remaining),
                        )
                    except requests.RequestException:
                        return False
                    # An unavailable read is not evidence of deletion.
                    if response.status_code != 404:
                        return False
                    matched += 1
                return True

            confirmed = wait_until(
                committed,
                timeout_s=max(0.0, observe_until - time.monotonic()),
                interval_s=0.1,
            )
            assert confirmed, (
                "uncertain transaction did not expose every expected document mutation; "
                f"read passes={passes}, last pass matched={matched}/{len(docs) + len(deletes)}"
            )
            print("batch effects confirmed by document reads; batch was not replayed")
            return None
        assert isinstance(batch, dict)
        return batch
    except (AssertionError, requests.RequestException) as exc:
        # Preserve routing and proposal diagnostics for unresolved outcomes
        # before teardown removes this six-process cluster.
        raise AssertionError(
            f"table {table_name} batch failed: {exc}; "
            f"last_status={last_response.status_code if last_response is not None else None}; "
            f"last_headers={dict(last_response.headers) if last_response is not None else None}; "
            f"last_response={last_response.text if last_response is not None else None}\n"
            f"{cluster.debug_logs()}"
        ) from exc


def _delete_cluster_table_and_observe(
    cluster,
    session: requests.Session,
    table_name: str,
    table_id: int,
    group_ids: set[int],
    *,
    timeout_s=30.0,
) -> None:
    deleted = session.delete(
        f"{cluster.data_api_urls[0]}/tables/{table_name}", timeout=timeout_s
    )
    known_commit = deleted.status_code == 204 or (
        deleted.status_code == 202
        and deleted.json().get("status")
        in {
            "committed_visibility_pending",
            "committed_repair_required",
            "committed_repair_unavailable",
        }
    )
    unknown = (
        deleted.status_code == 409
        and deleted.headers.get("X-Antfly-Raft-Mutation-Outcome") == "unknown-v1"
        and deleted.text.strip()
        == "table mutation outcome is unknown; observe table state before retrying"
    )
    assert known_commit or unknown, f"delete={deleted.text}\n{cluster.debug_logs()}"

    # Observe the original table/range identities disappearing everywhere. Never
    # replay an uncertain delete, which could otherwise delete a restored table.
    def absent() -> bool:
        cluster.assert_processes_alive()
        return cluster.table_absent_on_all_metadata_nodes(
            table_name, table_id, group_ids
        )

    assert wait_until(absent, timeout_s=timeout_s, interval_s=0.5), (
        f"table remained in metadata after delete; status={deleted.status_code}; "
        f"response={deleted.text}\n{cluster.debug_logs()}"
    )


def _restore_admission_job_id(
    response: requests.Response, key: str, previous: str | None
) -> str:
    """Only explicit unknown admission permits replay after dispatch."""
    assert response.status_code in (202, 503), response.text[:250]
    body = response.json()
    if response.status_code == 503:
        assert body.get("admission_outcome") == "unknown", response.text[:250]
        assert body["idempotency_key"] == key
    job_id = body["job_id"]
    assert isinstance(job_id, str) and job_id
    if previous is not None:
        assert job_id == previous
    return job_id


def _is_metadata_not_leader_response(response: requests.Response) -> bool:
    return response.headers.get("X-Antfly-Metadata-Not-Leader", "").lower() == "true"


def _metadata_status_observations(statuses: list[dict | None]) -> list[dict | None]:
    """Keep leader-discovery failures compact and operationally useful."""
    fields = (
        "metadata_raft_local_node_id",
        "metadata_raft_role",
        "metadata_raft_leader_id",
        "metadata_raft_term",
        "metadata_raft_commit_index",
        "metadata_raft_applied_index",
        "metadata_raft_local_voter",
    )
    return [
        {field: status.get(field) for field in fields} if status else None
        for status in statuses
    ]


def _metadata_status(
    node_id: int,
    *,
    term: int,
    leader_id: int | None,
    role: str = "follower",
    voter: bool = True,
) -> dict:
    """Build a focused status fixture for leader-discovery contract tests."""
    return {
        "metadata_raft_local_node_id": node_id,
        "metadata_raft_term": term,
        "metadata_raft_leader_id": leader_id,
        "metadata_raft_role": role,
        "metadata_raft_local_voter": voter,
    }


def test_metadata_quorum_leader_discovery_tolerates_one_stale_follower() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=2),
        _metadata_status(2, term=8, leader_id=2, role="leader"),
        _metadata_status(3, term=7, leader_id=1),
    ]
    assert metadata_quorum_leader_id(statuses, cluster_size=3) == 2


def test_metadata_quorum_leader_discovery_keeps_node_ids_truthy() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=1, role="leader"),
        _metadata_status(2, term=8, leader_id=1),
        _metadata_status(3, term=8, leader_id=1),
    ]
    # Readiness polling treats falsey values as pending, so carry Raft's
    # one-based node ID and convert to a zero-based URL index only at the edge.
    assert metadata_quorum_leader_id(statuses, cluster_size=3) == 1


def test_wait_until_explicit_readiness_accepts_zero() -> None:
    assert (
        wait_until(
            lambda: 0,
            timeout_s=0.1,
            interval_s=0.01,
            ready_when=lambda value: value is not None,
        )
        == 0
    )


def test_metadata_quorum_leader_discovery_requires_a_quorum() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=2),
        _metadata_status(2, term=8, leader_id=2, role="leader", voter=False),
        None,
    ]
    assert metadata_quorum_leader_id(statuses, cluster_size=3) is None


def test_metadata_quorum_leader_discovery_requires_self_confirmation() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=2),
        _metadata_status(2, term=8, leader_id=2),
        _metadata_status(3, term=7, leader_id=1),
    ]
    assert metadata_quorum_leader_id(statuses, cluster_size=3) is None


def _ranked_control(c, action, epoch=None, *, node=0, expected=200, auth=True):
    body = {
        "action": action,
        "incarnation": c.catalog_incarnation,
        "generation": c.voter_generation or "",
    }
    if epoch is not None:
        body["expected_epoch"] = epoch

    def send():
        r = requests.post(
            c.metadata_admin_urls[node] + "/internal/v1/catalog/ranked-sql",
            json=body,
            headers=internal_service_headers() if auth else {},
            timeout=8,
        )
        return r

    response = send()
    if expected == 200:

        def applied():
            nonlocal response
            if response.status_code == 503:
                response = send()
            return response.status_code != 503

        assert wait_until(applied, timeout_s=15), response.text[:200]
    assert response.status_code == expected, response.text[:200]
    if expected == 200:
        ack = response.json()
        assert ack["version"] == 1 and ack["node"] == node + 1
        assert (
            ack["incarnation"] == c.catalog_incarnation
            and ack["generation"] == body["generation"]
        )
        return ack


class ThreeByThreeBackupCluster:
    data_node_count = 3
    repair_placements = False
    voter_generation = None
    quorum_ranked_sql = False
    auth_enabled = False
    enroll_quepaxa_roots = False
    index_storage_workspace: Path | None = None

    @property
    def data_status_requires_auth(self) -> bool:
        return self.auth_enabled or bool(
            os.environ.get("ANTFLY_TRUSTED_PRINCIPAL_SECRET")
        )

    # Use the executable's production Raft/control cadence. A 5 ms Raft tick
    # makes real disk sync latency exceed the election budget on CI storage.
    def __init__(
        self,
        binary: str,
        *,
        online_merge_enabled: bool | None = None,
        root_parent: Path | None = None,
        data_volumes: tuple[Path | None, ...] | None = None,
        backend="raft",
        data_backend: str | None = None,
        automatic_split_bytes: int | None = None,
        shard_limits: tuple[int, int] = (1, 2),
        automatic_merge_age_ms: int | None = None,
        metadata_binary: str | None = None,
        data_binary: str | None = None,
        cli_binary: str | None = None,
        protect_primary: bool = False,
        protect_raft_transfer: bool = False,
        transfer_key_id: str = "test",
        data_health: bool = False,
        protect_quepaxa_replica: bool = False,
        data_wal_keyring: Path | None = None,
        auth_enabled: bool | None = None,
        metadata_auth_enabled: bool = True,
        shared_bootstrap_admin: bool = False,
        enroll_store_roots: bool = False,
        catalog_compact_after_entries: int | None = None,
        repair_placements: bool = False,
        default_shards_per_table: int = 3,
        data_voters: int | None = None,
        document_artifacts=None,
        inference_config=None,
        native_secret_key=None,
        quorum_ranked_sql=False,
        repair_failed_stores: bool = False,
        protect_raft_wal: bool = False,
        snapshot_enrollment_nodes: Iterable[int] | None = None,
    ):
        self.snapshot_enrollment_nodes = snapshot_enrollment_nodes
        self.binary = binary
        self.metadata_command_prefix = (
            (metadata_binary,) if metadata_binary else (binary, "metadata")
        )
        self.data_command_prefix = (data_binary,) if data_binary else (binary, "data")
        self.cli_binary = cli_binary or binary
        self.backend = backend
        self.quorum_ranked_sql = quorum_ranked_sql
        self.data_backend = backend if data_backend is None else data_backend
        if data_voters is None:
            data_voters = self.data_node_count
        self.data_node_ids = range(4, 4 + data_voters)
        self.additional_data_ports: dict[int, tuple[int, ...]] = {}
        self.metadata_auth_enabled = metadata_auth_enabled
        self.enroll_store_roots = enroll_store_roots
        self.catalog_compact_after_entries = catalog_compact_after_entries
        self.repair_placements = repair_placements or self.repair_placements
        self.default_shards_per_table = default_shards_per_table
        self.document_artifacts = document_artifacts
        self.inference_config = inference_config
        self.native_secret_key = native_secret_key
        if auth_enabled is not None:
            self.auth_enabled = auth_enabled
        self.process_env = dict(os.environ)
        if shared_bootstrap_admin:
            self.process_env["ANTFLY_BOOTSTRAP_ADMIN_INSTANCE"] = secrets.token_hex(16)
        self.repair_failed_stores = repair_failed_stores
        self.voter_primary_keyrings: dict[int, Path] = {}
        self.voter_consensus_keyrings: dict[int, dict[str, str]] = {}
        self.data_wal_keyring = data_wal_keyring
        if self.auth_enabled:
            self.process_env["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"] = (
                AUTH_BOOTSTRAP_PASSWORD
            )
        self.catalog_incarnation = None
        if backend == "quepaxa":
            self.process_env["ANTFLY_QUEPAXA_PEER_KEY"] = secrets.token_hex(32)
            # The incarnation is a public identifier shared by the voters.
            self.catalog_incarnation = uuid.uuid4().hex
        self.online_merge_enabled = online_merge_enabled
        self.shard_limits = shard_limits
        self.automatic_split_bytes = automatic_split_bytes
        self.automatic_merge_age_ms = automatic_merge_age_ms
        self.host = "127.0.0.1"
        self.table_ids: dict[str, int] = {}
        with ExitStack() as setup:
            self.tempdir = tempfile.TemporaryDirectory(
                prefix="antfly-zig-metadata-backup-e2e-", dir=root_parent
            )
            setup.callback(self.tempdir.cleanup)
            # Use one physical root for the voters and the offline inventory.
            # macOS TMPDIR commonly starts with the /var symlink.
            self.root = Path(self.tempdir.name).resolve(strict=True)
            if backend == "quepaxa" or protect_primary:
                roles = []
                if protect_primary or protect_quepaxa_replica or protect_raft_transfer:
                    roles.append("PRIMARY")
                if protect_raft_transfer:
                    assert backend == "raft" and protect_primary
                    roles.extend(("DATA", "DATA_SNAPSHOT"))
                    self.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"] = (
                        secrets.token_hex(16)
                    )
                if protect_raft_wal:
                    assert protect_raft_transfer
                    roles.extend(("WAL", "METADATA"))
                if protect_quepaxa_replica:
                    roles.extend(("WAL", "METADATA", "DATA", "DATA_SNAPSHOT"))
                    self.process_env.setdefault(
                        "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", secrets.token_hex(16)
                    )
                for role in roles:
                    setting = f"ANTFLY_{backend.upper()}_{role}_KEYRING"
                    if self.process_env.get(setting):
                        continue
                    key_id = transfer_key_id if role == "DATA_SNAPSHOT" else "test"
                    keyring = self.root / f"{role.lower()}-keyring.json"
                    write_private_fixture(
                        keyring,
                        {
                            "active": key_id,
                            "keys": [{"id": key_id, "key": secrets.token_hex(32)}],
                        },
                    )
                    self.process_env[setting] = str(keyring)
            self.data_volumes = (
                tuple(path or self.root for path in data_volumes)
                if data_volumes is not None
                else (self.root,) * data_voters
            )
            assert len(self.data_volumes) == data_voters
            self.port_reservations = LoopbackPortReservations(self.host)
            setup.callback(self.port_reservations.close)

            self.metadata_raft_ports = list(self.port_reservations.reserve_many(3))
            self.metadata_admin_ports = list(self.port_reservations.reserve_many(3))
            self.metadata_admin_urls = [
                f"http://{self.host}:{port}" for port in self.metadata_admin_ports
            ]
            self.metadata_public_urls = [
                antfly_public_api_url(
                    f"http://admin:{AUTH_BOOTSTRAP_PASSWORD}@{self.host}:{port}"
                    if metadata_auth_enabled
                    else f"http://{self.host}:{port}",
                    root=ANTFLY_PUBLIC_API_ROOT,
                )
                for port in self.metadata_admin_ports
            ]
            self.data_ports = list(self.port_reservations.reserve_many(data_voters))
            self.data_raft_ports = list(
                self.port_reservations.reserve_many(data_voters)
            )
            self.data_health_ports = (
                list(self.port_reservations.reserve_many(data_voters))
                if data_health
                else []
            )
            self.data_urls = [f"http://{self.host}:{port}" for port in self.data_ports]
            self.data_api_urls = [
                antfly_public_api_url(url, root=ANTFLY_PUBLIC_API_ROOT)
                for url in self.data_urls
            ]

            self.config_path = self.root / "antfly-metadata-cluster.json"
            self._write_config()

            self.metadata_log_paths = [
                self.root / f"metadata-{node_id}.log" for node_id in range(1, 4)
            ]
            self.metadata_log_files = [
                setup.enter_context(path.open("w")) for path in self.metadata_log_paths
            ]
            self.data_log_paths = [
                self.root / f"data-{node_id}.log" for node_id in self.data_node_ids
            ]
            self.data_log_files = [
                setup.enter_context(path.open("w")) for path in self.data_log_paths
            ]

            self.metadata_procs: list[subprocess.Popen[str]] = []
            self.data_procs: list[subprocess.Popen[str]] = []
            self.last_metadata_statuses: list[dict | None] = []
            self.last_metadata_snapshots: list[dict | None] = []
            self.last_metadata_snapshot_observations: list[dict] = []
            self._metadata_probe_executor = ThreadPoolExecutor(
                max_workers=len(self.metadata_admin_urls),
                thread_name_prefix="metadata-probe",
            )
            self._metadata_probe_executor_shutdown = False
            setup.callback(
                self._metadata_probe_executor.shutdown,
                wait=True,
                cancel_futures=True,
            )
            setup.pop_all()

        try:
            self._start()
        except BaseException:
            self.stop(test_failed=True)
            raise

    def _write_config(self) -> None:
        metadata = {
            "orchestration_urls": {
                str(node_id): self.metadata_admin_urls[node_id - 1]
                for node_id in range(1, 4)
            },
            "raft_urls": {
                str(
                    node_id
                ): f"http://{self.host}:{self.metadata_raft_ports[node_id - 1]}"
                for node_id in range(1, 4)
            },
        }
        shard_allocation = (
            {
                "default_shards_per_table": 1,
                "disable_shard_alloc": False,
                "max_shard_size_bytes": self.automatic_split_bytes,
                "min_shards_per_table": self.shard_limits[0],
                "max_shards_per_table": self.shard_limits[1],
            }
            if self.automatic_split_bytes is not None
            else {}
        )
        if self.automatic_merge_age_ms is not None:
            shard_allocation["min_shard_merge_age_millis"] = self.automatic_merge_age_ms
        config = {
            "metadata": metadata,
            "remote_content": {"security": {"block_private_ips": False}},
            "connections": _e2e_backup_connections(),
            "replication_factor": 3,
            "default_shards_per_table": self.default_shards_per_table,
            **shard_allocation,
        }
        if self.inference_config is not None:
            config["connections"].update(self.inference_config["connections"])
            config["secrets"] = self.inference_config["secrets"]
            config["public_inference"] = {"enabled": True}
            config["connectors"] = {"chatgpt": {"enabled": False}}
        if self.document_artifacts is not None:
            from test_cdc import _cdc_artifact_config

            artifact_config = _cdc_artifact_config(
                self.document_artifacts,
                self.root / "artifact-io",
                deployment_mode="distributed",
            )
            config["storage"] = artifact_config["storage"]
            config["connections"].update(artifact_config["connections"])
        self.data_config_path = self.config_path
        if self.native_secret_key:
            keyring = self.root / "test-keyring.json"
            write_private_fixture(
                keyring,
                {
                    "active": "one",
                    "keys": [{"id": "one", "key": os.urandom(32).hex()}],
                },
            )
            credential = self.root / "test-reader.key"
            write_private_fixture(credential, os.urandom(32).hex())
            reader = {"name": "data", "credential_path": str(credential)}
            secrets = config.setdefault("secrets", {})
            secrets["native"] = {
                "backend": "distributed",
                "reader": {**reader, "urls": self.metadata_admin_urls},
            }
            self.data_config_path = self.root / "antfly-data-cluster.json"
            write_private_fixture(self.data_config_path, config)
            secrets["native"] = {
                "backend": "distributed",
                "keyring_path": str(keyring),
                "grants": [{**reader, "keys": [self.native_secret_key]}],
            }
        write_private_fixture(self.config_path, config)

    def _metadata_command(self, node_id: int, *, recover=False) -> list[str]:
        command = [
            *self.metadata_command_prefix,
            "--config",
            str(self.config_path),
            "--id",
            str(node_id),
            "--raft-host",
            self.host,
            "--raft-port",
            str(self.metadata_raft_ports[node_id - 1]),
            "--api-host",
            self.host,
            "--api-port",
            str(self.metadata_admin_ports[node_id - 1]),
            "--health",
            "false",
            "--auth",
            str(self.metadata_auth_enabled).lower(),
            "--data-dir",
            str(self.root / f"metadata-{node_id}"),
            "--replica-root-dir",
            str(self.root / f"metadata-{node_id}-replicas"),
            "--replica-catalog-path",
            str(self.root / f"metadata-{node_id}-catalog.txt"),
            "--snapshot-root-dir",
            str(self.root / f"metadata-{node_id}-snapshots"),
        ]
        if self.online_merge_enabled is not None:
            command.extend(
                ["--online-merge-enabled", str(self.online_merge_enabled).lower()]
            )
        if self.backend == "quepaxa":
            profile = self.root / f"metadata-{node_id}-quepaxa.json"
            write_private_fixture(
                profile,
                {
                    "group": (1 << 63) | 1,
                    "incarnation": self.catalog_incarnation,
                    "mode": "recover" if recover else "provision",
                    "initial_placement": True,
                    **(
                        {"voter_generation": self.voter_generation}
                        if self.voter_generation is not None
                        else {}
                    ),
                    **({"quorum_ranked_sql": True} if self.quorum_ranked_sql else {}),
                    "initial_placement_backend": self.data_backend,
                    "repair_placements": self.repair_placements,
                    **(
                        {"compact_after_entries": self.catalog_compact_after_entries}
                        if self.catalog_compact_after_entries is not None
                        else {}
                    ),
                    **(
                        {"repair_failed_stores": True}
                        if self.repair_failed_stores
                        else {}
                    ),
                    **(
                        {"five_voter_shards": True}
                        if len(self.data_node_ids) == 5
                        else {}
                    ),
                },
            )
            command.extend(["--quepaxa-catalog", str(profile)])
        return command

    def _data_command(self, index: int) -> list[str]:
        return self._data_node_command(
            index + 4, self.data_ports[index], self.data_raft_ports[index]
        )

    def _data_volume(self, node_id: int) -> Path:
        # A replacement outside the initial roster starts under the fixture root.
        return (
            self.data_volumes[node_id - 4]
            if node_id in self.data_node_ids
            else self.root
        )

    def _data_node_command(
        self, node_id: int, api_port: int, peer_port: int
    ) -> list[str]:
        volume = self._data_volume(node_id)
        command = [
            *self.data_command_prefix,
            "--config",
            str(self.data_config_path),
            "--api-host",
            self.host,
            "--api-port",
            str(api_port),
            "--raft-host",
            self.host,
            "--raft-port",
            str(peer_port),
            "--node-id",
            str(node_id),
            "--store-id",
            str(node_id),
            "--store-role",
            "data",
            "--health",
            "true" if self.data_health_ports else "false",
            "--data-dir",
            str(volume / f"data-{node_id}"),
            "--replica-root-dir",
            str(volume / f"data-{node_id}-replicas"),
            "--replica-catalog-path",
            str(volume / f"data-{node_id}-catalog.txt"),
            "--snapshot-root-dir",
            str(volume / f"data-{node_id}-snapshots"),
        ]
        if self.data_health_ports:
            command.extend(["--health-port", str(self.data_health_ports[node_id - 4])])
        for url in self.metadata_admin_urls:
            command.extend(["--metadata-api", url])
        if self.auth_enabled:
            command.extend(["--auth", "true"])
        if self.data_backend == "quepaxa":
            command.append("--quepaxa-data")
            if self.quorum_ranked_sql:
                command.append("--quorum-ranked-sql")
        return command

    def _metadata_listener_ports(self, index):
        return (self.metadata_raft_ports[index], self.metadata_admin_ports[index])

    @contextmanager
    def additional_data_frontend(self, *, offset=0):
        from process_lifecycle import stop_processes

        # Start after placement so participant RPCs leave this process even
        # when the same three voters host every shard.
        node_id = self.data_node_ids.stop + offset
        ports = self.additional_data_ports.get(node_id)
        if ports is None:
            ports = self.port_reservations.reserve_many(2)
            self.additional_data_ports[node_id] = ports
        url = antfly_public_api_url(f"http://{self.host}:{ports[0]}")
        path = self.root / f"data-{node_id}.log"
        with path.open("a") as log:
            proc = self.port_reservations.handoff_to(
                ports,
                lambda: subprocess.Popen(
                    debuggable_command(self._data_node_command(node_id, *ports)),
                    env=self.process_env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    cwd=REPO_ROOT,
                ),
            )
            try:
                assert wait_for_server(
                    url,
                    timeout=30,
                    allow_unauthorized=self.data_status_requires_auth,
                    processes=[(f"data-{node_id}", proc)],
                ), _read_log_tail(path)
                yield url, path, proc
            finally:
                stop_processes([proc])

    def _data_listener_ports(self, index):
        ports = (self.data_ports[index], self.data_raft_ports[index])
        return (
            (*ports, self.data_health_ports[index]) if self.data_health_ports else ports
        )

    def _start(self) -> None:
        for i in range(3):
            command = self._metadata_command(i + 1)
            proc = self.port_reservations.handoff_to(
                self._metadata_listener_ports(i),
                lambda command=command, log_file=self.metadata_log_files[i]: (
                    subprocess.Popen(
                        debuggable_command(command),
                        env={
                            **self.process_env,
                            "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
                        },
                        stdout=log_file,
                        stderr=subprocess.STDOUT,
                        cwd=REPO_ROOT,
                    )
                ),
            )
            self.metadata_procs.append(proc)

        metadata_processes = [
            (f"metadata-{i + 1}", proc) for i, proc in enumerate(self.metadata_procs)
        ]

        def metadata_ready(url):
            return wait_for_server(
                url,
                path=self.metadata_ready_path,
                timeout=30.0,
                processes=metadata_processes,
            )

        for url, live in zip(
            self.metadata_admin_urls,
            self._metadata_probe_executor.map(metadata_ready, self.metadata_admin_urls),
            strict=True,
        ):
            if not live:
                raise RuntimeError(
                    f"metadata server failed to start at {url}\n{self.debug_logs()}"
                )

        if (
            self.backend == "raft"
            and self.metadata_stable_leader_id(timeout_s=30.0) is None
        ):
            raise RuntimeError(
                "metadata cluster did not elect a leader; "
                "last_statuses="
                f"{_metadata_status_observations(self.last_metadata_statuses)!r}\n"
                f"{self.debug_logs()}"
            )

        for i, data_api_url in enumerate(self.data_api_urls):
            data_command = self._data_command(i)
            if self.data_wal_keyring:
                assert self.data_backend == "quepaxa"
                self.voter_consensus_keyrings[i + 4] = {
                    "ANTFLY_QUEPAXA_WAL_KEYRING": str(self.data_wal_keyring)
                }
            proc = self.port_reservations.handoff_to(
                self._data_listener_ports(i),
                lambda command=data_command, log_file=self.data_log_files[i]: (
                    subprocess.Popen(
                        debuggable_command(command),
                        env={
                            **self.process_env,
                            **self.voter_consensus_keyrings.get(i + 4, {}),
                        },
                        stdout=log_file,
                        stderr=subprocess.STDOUT,
                        cwd=REPO_ROOT,
                    )
                ),
            )
            self.data_procs.append(proc)
        # Every process starts before readiness joins. Preserve fresh roots and
        # per-node leases while overlapping independent open/listener work.
        processes = [(f"data-{i + 4}", proc) for i, proc in enumerate(self.data_procs)]
        processes.extend(
            (f"metadata-{i + 1}", proc) for i, proc in enumerate(self.metadata_procs)
        )

        def ready(url):
            return wait_for_server(
                url,
                timeout=30.0,
                processes=processes,
                allow_unauthorized=self.data_status_requires_auth,
            )

        for url, live in zip(
            self.data_api_urls,
            self._metadata_probe_executor.map(ready, self.data_api_urls),
            strict=True,
        ):
            if not live:
                raise RuntimeError(
                    f"data server failed to start at {url}\n{self.debug_logs()}"
                )

        if not wait_until(
            self.all_data_nodes_registered,
            timeout_s=60.0,
            interval_s=0.5,
        ):
            raise RuntimeError(
                "data nodes did not register on every metadata node\n"
                f"{self.debug_logs()}"
            )
        if self.backend == "quepaxa" and (
            self.enroll_store_roots
            or self.enroll_quepaxa_roots
            or self.automatic_split_bytes is not None
        ):
            self._enroll_store_roots()
        if self.backend == "raft":
            self._enroll_store_roots(nodes=self.snapshot_enrollment_nodes)

    @property
    def metadata_ready_path(self) -> str:
        return "/readyz" if self.backend == "quepaxa" else "/metadata/v1/status"

    def _enroll_store_roots(self, nodes: Iterable[int] | None = None) -> None:
        target = 0
        if self.backend == "raft":
            leader = self.metadata_stable_leader_id(timeout_s=30)
            assert leader is not None, self.debug_logs()
            target = leader - 1

        def read_incarnation():
            # Only the catalog identity is needed. Avoid the table-name
            # annotation RPCs and retry only the read before signing anything.
            self.assert_processes_alive()
            try:
                response = self.metadata_snapshot_response(target, request_timeout_s=5)
            except (requests.ConnectionError, requests.Timeout):
                return None
            if response.status_code == 503:
                return None
            return _check_response(response)["status"]["metadata_incarnation"]

        incarnation = wait_until(read_incarnation, timeout_s=30, interval_s=0.25)
        assert isinstance(incarnation, str) and incarnation.strip(), self.debug_logs()
        # Pin the Raft catalog once, before signing any enrollment. QuePaxa
        # already has its identity from the independently generated config.
        if self.catalog_incarnation is None:
            assert self.backend == "raft"
            self.catalog_incarnation = incarnation
        assert self.catalog_incarnation == incarnation, "catalog incarnation changed"

        def current_api_url(remaining):
            self.assert_processes_alive()
            current = self.metadata_leader_id_once(request_timeout_s=min(1, remaining))
            return None if current is None else self.metadata_public_urls[current - 1]

        for node_id in self.data_node_ids if nodes is None else nodes:
            proof = self._store_root_proof(node_id, incarnation)
            if (self.backend == "quepaxa" and not self.auth_enabled) or (
                self.backend == "raft" and not self.metadata_auth_enabled
            ):
                self._enroll_root_internally(proof)
            elif self.backend == "quepaxa":
                # All data gateways observe the same catalog. An ambiguous
                # submission permits only status reads on subsequent routes.
                routes = cycle(self.data_api_urls)
                _enroll_store_root_once(
                    requests, None, proof, resolve_api_url=lambda _: next(routes)
                )
            else:
                _enroll_store_root_once(
                    requests,
                    self.metadata_public_urls[target],
                    proof,
                    resolve_api_url=current_api_url,
                )

    def _admin_catalog(self, voter, query):
        body = json.dumps(query).encode()
        return requests.post(
            f"{voter}/internal/v1/system-catalog",
            data=body,
            headers={
                **internal_service_headers(),
                **setting_authority_header(body, "admin"),
                "Content-Type": "application/json",
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
            timeout=6,
        )

    def _replacement_roots(self, nodes):
        roots = {}
        for node in nodes:
            replica = self._data_volume(node) / f"data-{node}-replicas"
            raw = (replica / "root_identity.checkpoint").read_bytes()
            roots[node] = int.from_bytes(data_root_id(raw), "little")
        return roots

    def _assert_activation(self, group, original, successors, roots):
        return reconcile_activation(
            voters=[1, 2, 3],
            incarnation=self.catalog_incarnation,
            **self._activation_handoff(group, original, successors, roots, 1),
        )

    def _activation_records(self, group, epoch):
        query = {"group": group, "predecessor_epoch": epoch}

        def read(voter, operation, **options):
            def fetch():
                response = self._admin_catalog(voter, {operation: query | options})
                if response.status_code == 503:
                    return None
                return _check_response(response)

            value = wait_until(fetch, timeout_s=15)
            assert value, (voter, operation, options)
            return value

        records = {}
        for node, voter in enumerate(self.metadata_admin_urls, 1):
            records[str(node)] = dict(
                plan=read(voter, "quepaxa_successor_plan"),
                ready=read(voter, "quepaxa_successor_ready_cut"),
                active=read(voter, "quepaxa_successor_ready_cut", active=True),
            )
        return records

    def _activation_handoff(self, group, original, successors, roots, epoch):
        applications = set()
        for node in successors:
            root = self._data_volume(node) / f"data-{node}-replicas"
            wal = root / QuePaxaShard.wal_path(group, node, epoch + 1)
            applications.add(_quepaxa_application(wal, group))
        (application,) = applications
        assert self._replacement_roots(successors) == {n: roots[n] for n in successors}
        return dict(
            records=self._activation_records(group, epoch),
            shard=QuePaxaShard(group, application, epoch),
            predecessor={node: roots[node] for node in original},
            successor={node: roots[node] for node in successors},
        )

    def _store_root_proof(self, node_id, incarnation):
        return _store_root_proof(
            self.cli_binary, self._data_volume(node_id), node_id, incarnation
        )

    def _enroll_root_internally(self, proof: dict) -> None:
        # Keep the CLI representation intact. Internal identity and Ed25519
        # fields are byte arrays, while the ML-DSA binding stays hexadecimal.
        assert proof.get("replaces_root") is None
        identity = dict(proof["identity"])
        identity["root_incarnation"] = int(identity["root_incarnation"])
        identity["public_key"] = list(bytes.fromhex(identity["public_key"]))
        if "pq_key_id" in identity:
            identity["pq_key_id"] = list(bytes.fromhex(identity["pq_key_id"]))
        proof = dict(
            proof, identity=identity, signature=list(bytes.fromhex(proof["signature"]))
        )
        deadline = time.monotonic() + 45

        def call(voter, query):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise requests.Timeout("store root enrollment deadline expired")
            body = json.dumps(query).encode()
            return requests.post(
                f"{voter}/internal/v1/system-catalog",
                data=body,
                headers={
                    **internal_service_headers(),
                    **setting_authority_header(body, "admin"),
                    "Content-Type": "application/json",
                    "X-Antfly-Raft-Mutation-Remaining-Ms": str(
                        max(1, min(5000, int(remaining * 1000)))
                    ),
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=min(6, remaining),
            )

        def authorities():
            if self.backend == "quepaxa":
                return self.metadata_admin_urls
            leader = self.metadata_leader_id_once(request_timeout_s=1)
            return [] if leader is None else [self.metadata_admin_urls[leader - 1]]

        def confirmed():
            voters = authorities()
            if not voters:
                return False
            for voter in voters:
                try:
                    response = call(voter, {"store_root_enrollment_status": identity})
                except (requests.ConnectionError, requests.Timeout):
                    return False
                if response.status_code in (404, 503):
                    return False
                assert _check_response(response) == identity
            return True

        # Only explicit non-application permits a new submission. After
        # transport loss or an unknown outcome, observe the exact identity.
        attempt = 0
        while time.monotonic() < deadline:
            voters = authorities()
            if not voters:
                time.sleep(0.2)
                continue
            voter = voters[attempt % len(voters)]
            attempt += 1
            try:
                response = call(voter, {"store_root_enroll": proof})
            except (requests.ConnectionError, requests.Timeout):
                response = None
            if response is not None:
                outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                if response.ok:
                    assert response.json() == identity
                elif response.status_code == 503 and outcome == "not-applied-v1":
                    if wait_until(
                        confirmed, timeout_s=max(0, min(2, deadline - time.monotonic()))
                    ):
                        return
                    continue
                elif response.status_code != 503 or outcome != "unknown-v1":
                    _check_response(response)
            assert wait_until(
                confirmed, timeout_s=max(0, deadline - time.monotonic())
            ), self.debug_logs()
            return
        pytest.fail(
            f"store root enrollment {identity['store_id']} did not converge\n{self.debug_logs()}"
        )

    def metadata_snapshot_response(
        self, index: int, *, request_timeout_s: float
    ) -> requests.Response:
        url = self.metadata_admin_urls[index]
        if self.backend == "quepaxa":
            return requests.post(
                f"{url}/internal/v1/catalog/linearizable-snapshot",
                json={},
                headers=internal_service_headers(),
                timeout=request_timeout_s,
            )
        return requests.get(
            f"{url}/metadata/v1/admin/snapshot", timeout=request_timeout_s
        )

    def metadata_snapshot(self, index: int, *, request_timeout_s: float = 1.0) -> dict:
        response = self.metadata_snapshot_response(
            index, request_timeout_s=request_timeout_s
        )
        return annotate_metadata_table_names(
            _check_response(response), self.data_api_urls, timeout_s=request_timeout_s
        )

    def metadata_snapshots(
        self, *, request_timeout_s: float = 1.0, annotate_names: bool = True
    ) -> list[dict | None]:
        observations: list[dict] = [
            {"node_id": index + 1, "elapsed_ms": 0, "error": None}
            for index in range(len(self.metadata_admin_urls))
        ]

        def fetch(index: int) -> dict | None:
            started = time.monotonic()
            try:
                # Physical membership checks need only the authoritative
                # metadata endpoints. Avoid probing every gateway while a
                # replica is offline or replaying a checkpoint.
                if annotate_names:
                    snapshot = self.metadata_snapshot(
                        index, request_timeout_s=request_timeout_s
                    )
                else:
                    response = self.metadata_snapshot_response(
                        index, request_timeout_s=request_timeout_s
                    )
                    if response.status_code in (502, 503, 504):
                        observations[index]["error"] = f"HTTP {response.status_code}"
                        return None
                    assert response.status_code == 200, response.status_code
                    snapshot = _check_response(response)
                return snapshot
            except (AssertionError, requests.RequestException, ValueError) as exc:
                if not annotate_names and not isinstance(
                    exc, (requests.ConnectionError, requests.Timeout)
                ):
                    raise
                observations[index]["error"] = f"{type(exc).__name__}: {exc}"
                return None
            finally:
                observations[index]["elapsed_ms"] = round(
                    (time.monotonic() - started) * 1000, 1
                )

        snapshots = list(
            self._metadata_probe_executor.map(
                fetch, range(len(self.metadata_admin_urls))
            )
        )
        self.last_metadata_snapshots = snapshots
        self.last_metadata_snapshot_observations = observations
        return snapshots

    def all_data_nodes_registered(self) -> bool:
        self.assert_processes_alive()
        expected_node_ids = set(self.data_node_ids)
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return False
        for snapshot in snapshots:
            assert snapshot is not None
            registered = {
                int(store.get("node_id", 0))
                for store in snapshot.get("stores", [])
                if isinstance(store, dict)
            }
            if not expected_node_ids.issubset(registered):
                return False
        return True

    def refresh_table_identity(
        self, table_name: str, session: requests.Session | None = None
    ) -> bool:
        # Restore publishes a fresh physical owner behind the logical name.
        # Capture its authoritative public binding before topology convergence.
        for base in self.data_api_urls:
            try:
                get = requests.get if session is None else session.get
                response = get(f"{base}/tables/{table_name}", timeout=1.0)
            except requests.RequestException:
                continue
            if response.status_code in (404, 503):
                continue
            response.raise_for_status()
            self.table_ids[table_name] = int(response.json()["table_id"])
            return True
        return False

    def fully_replicated_topology(
        self,
        table_name: str,
        *,
        shard_count: int = 3,
        replica_count: int | None = None,
        node_ids: Iterable[int] | None = None,
    ) -> tuple[int, set[int]] | None:
        self.assert_processes_alive()
        expected_node_ids = set(self.data_node_ids if node_ids is None else node_ids)
        expected_count = (
            len(expected_node_ids) if replica_count is None else replica_count
        )
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return None

        topology = None
        placements = None
        for snapshot in snapshots:
            assert snapshot is not None
            table_id = self.table_ids.get(table_name) or next(
                (
                    int(table.get("table_id", 0))
                    for table in snapshot.get("tables", [])
                    if isinstance(table, dict)
                    and table.get("logical_name", table.get("name")) == table_name
                ),
                None,
            )
            if table_id is None:
                return None
            group_ids = {
                int(record.get("group_id", 0))
                for record in snapshot.get("ranges", [])
                if isinstance(record, dict)
                and int(record.get("table_id", 0)) == table_id
            }
            if len(group_ids) != shard_count:
                return None

            placed_nodes_by_group = _placement_rosters(snapshot, group_ids)
            if any(
                len(placed_nodes) != expected_count
                or not placed_nodes.issubset(expected_node_ids)
                for placed_nodes in placed_nodes_by_group.values()
            ):
                return None
            if placements is not None and placements != placed_nodes_by_group:
                return None
            placements = placed_nodes_by_group

            statuses = {
                int(status.get("group_id", 0)): status
                for status in snapshot.get("merged_group_statuses", [])
                if isinstance(status, dict)
                and int(status.get("group_id", 0)) in group_ids
            }
            # The initial admission file survives voter retirement. When
            # moving replicas, use the current voter reports for the exact
            # placement on every catalog replica instead.
            if self.data_backend == "quepaxa" and not self.repair_placements:
                if not all(
                    (
                        self.data_volumes[node_id - 4]
                        / f"data-{node_id}-replicas"
                        / f"quepaxa-data-admitted-{group_id}"
                    ).is_file()
                    for group_id, nodes in placed_nodes_by_group.items()
                    for node_id in nodes
                ):
                    return None
            elif set(statuses) != group_ids or any(
                status.get("leader_known") is not (self.data_backend == "raft")
                or (
                    self.data_backend == "quepaxa" and not status.get("voter_set_known")
                )
                or status.get("voter_count_known") is not True
                or int(status.get("voter_count", 0)) != expected_count
                or int(status.get("healthy_voter_reports", 0)) < expected_count
                for status in statuses.values()
            ):
                return None
            observed = (table_id, group_ids)
            if topology is not None and topology != observed:
                return None
            topology = observed
        # Return the exact identities whose placement/status we just checked.
        # A second HTTP probe can time out even after convergence succeeded.
        return topology

    def restore_progress_cleared(self, table_name: str) -> bool:
        self.assert_processes_alive()
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return False
        expected_table_id = self.table_ids.get(table_name)
        for snapshot in snapshots:
            assert snapshot is not None
            table_id = next(
                (
                    int(table.get("table_id", 0))
                    for table in snapshot.get("tables", [])
                    if isinstance(table, dict)
                    and (
                        int(table.get("table_id", 0)) == expected_table_id
                        if expected_table_id is not None
                        else table.get("logical_name", table.get("name")) == table_name
                    )
                ),
                None,
            )
            if table_id is None:
                return False
            if any(
                isinstance(record, dict) and int(record.get("table_id", 0)) == table_id
                for record in snapshot.get("restore_progresses", [])
            ):
                return False
        return True

    def table_absent_on_all_metadata_nodes(
        self, table_name: str, table_id: int, group_ids: set[int]
    ) -> bool:
        self.assert_processes_alive()
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return False
        return all(
            not any(
                isinstance(table, dict) and int(table.get("table_id", 0)) == table_id
                for table in snapshot.get("tables", [])
            )
            and not any(
                isinstance(record, dict)
                and (
                    int(record.get("table_id", 0)) == table_id
                    or int(record.get("group_id", 0)) in group_ids
                )
                for record in snapshot.get("ranges", [])
            )
            and (
                self.backend != "quepaxa"
                or not any(
                    int(intent["record"]["group_id"]) in group_ids
                    for intent in snapshot.get("placement_intents", [])
                )
            )
            for snapshot in snapshots
            if snapshot is not None
        )

    def assert_processes_alive(
        self, *, offline_metadata: int | None = None, offline_data: tuple[int, ...] = ()
    ) -> None:
        exited = [
            f"metadata-{index + 1}: exit={proc.poll()}"
            for index, proc in enumerate(self.metadata_procs)
            if index != offline_metadata and proc.poll() is not None
        ]
        exited.extend(
            f"data-{index + 4}: exit={proc.poll()}"
            for index, proc in enumerate(self.data_procs)
            if index not in offline_data and proc.poll() is not None
        )
        if exited:
            raise AssertionError(
                f"cluster process exited: {', '.join(exited)}\n{self.debug_logs()}"
            )

    def remount_stopped_volume(self, volume_offline):
        """Drop the mount after all voters exit and reopen their diagnostics."""
        assert all(
            p.poll() is not None for p in (*self.metadata_procs, *self.data_procs)
        )
        # The fixture holds diagnostic streams open between restarts.
        for logs in (self.metadata_log_files, self.data_log_files):
            for log in logs:
                log.close()
        with volume_offline():
            assert not self.root.exists()
        for logs, paths in (
            (self.metadata_log_files, self.metadata_log_paths),
            (self.data_log_files, self.data_log_paths),
        ):
            for index, path in enumerate(paths):
                logs[index] = path.open("a")

    def restart_crashed_node(
        self, *, metadata: bool, index: int, startup_timeout_s: float = 30.0
    ) -> None:
        """Reopen one killed process from its existing Raft/owner directories."""
        self.restart_crashed_nodes(
            metadata=metadata, indices=(index,), startup_timeout_s=startup_timeout_s
        )

    def restart_crashed_nodes(
        self, *, metadata: bool, indices: Iterable[int], startup_timeout_s: float = 30.0
    ) -> None:
        """Launch the requested recovery quorum before waiting for readiness."""
        procs = self.metadata_procs if metadata else self.data_procs
        probes = []
        for index in indices:
            assert 0 <= index < len(procs)
            assert procs[index].poll() is not None, "restart requires a stopped node"
            if metadata:
                command = self._metadata_command(index + 1, recover=True)
                ports = self._metadata_listener_ports(index)
                log = self.metadata_log_files[index]
                url, path = self.metadata_admin_urls[index], self.metadata_ready_path
            else:
                command = self._data_command(index)
                ports = self._data_listener_ports(index)
                log = self.data_log_files[index]
                url, path = self.data_api_urls[index], "/status"
            env = self.process_env
            voter = index + (1 if metadata else 4)
            if voter in self.voter_consensus_keyrings:
                env = {**env, **self.voter_consensus_keyrings[voter]}
            if not metadata and index + 4 in self.voter_primary_keyrings:
                setting = f"ANTFLY_{self.data_backend.upper()}_PRIMARY_KEYRING"
                env = {**env, setting: str(self.voter_primary_keyrings[index + 4])}
            for port in ports:
                self.port_reservations.reserve_requested(port)
            procs[index] = self.port_reservations.handoff_to(
                ports,
                lambda: subprocess.Popen(
                    debuggable_command(command),
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    cwd=REPO_ROOT,
                ),
            )
            probes.append((index, url, path))
        for index, url, path in probes:
            assert wait_for_server(
                url,
                path=path,
                timeout=startup_timeout_s,
                allow_unauthorized=not metadata and self.data_status_requires_auth,
                processes=[(f"restarted node {index}", procs[index])],
            ), self.debug_logs()

    def restart_cold_majority(
        self,
        *,
        metadata: bool,
        voters=(1, 2),
        inspect_stopped: Callable[[], None] | None = None,
    ) -> None:
        """Crash one role and reopen only the selected quorum on its original disks."""
        processes = self.metadata_procs if metadata else self.data_procs
        for process in processes:
            process.kill()
        for process in processes:
            process.wait(timeout=10)
        if inspect_stopped is not None:
            inspect_stopped()
        with ThreadPoolExecutor(max_workers=len(voters)) as pool:
            restarts = [
                pool.submit(self.restart_crashed_node, metadata=metadata, index=index)
                for index in voters
            ]
            for restart in restarts:
                restart.result()

    def debug_logs(self) -> str:
        try:
            statuses = _metadata_status_observations(
                self.metadata_statuses(request_timeout_s=1.0)
            )
        except RuntimeError as exc:
            statuses = f"status probe unavailable: {exc}"
        for handle in self.metadata_log_files:
            handle.flush()
        for handle in self.data_log_files:
            handle.flush()
        parts = [
            f"[metadata-{i + 1}]\n{_read_log_tail(path)}"
            for i, path in enumerate(self.metadata_log_paths)
        ]
        parts.append(f"[live-metadata-statuses]\n{statuses!r}")
        parts.extend(
            f"[data-{i + 4}]\n{_read_log_tail(path)}"
            for i, path in enumerate(self.data_log_paths)
        )
        if self.last_metadata_snapshot_observations:
            parts.append(
                "[metadata-snapshot-observations]\n"
                f"{self.last_metadata_snapshot_observations!r}"
            )
        for index, snapshot in enumerate(self.last_metadata_snapshots, start=1):
            if snapshot is None:
                continue
            parts.append(
                f"[metadata-{index}-restore-state]\n"
                + json.dumps(
                    {
                        "ranges": snapshot.get("ranges", []),
                        "restore_progresses": snapshot.get("restore_progresses", []),
                    },
                    sort_keys=True,
                )
            )
        return "\n".join(parts)

    def metadata_statuses(self, *, request_timeout_s: float = 1.0) -> list[dict | None]:
        def fetch(url: str) -> dict | None:
            try:
                response = requests.get(
                    f"{url}/metadata/v1/status", timeout=request_timeout_s
                )
                return _check_response(response)
            except (AssertionError, requests.RequestException, ValueError):
                return None

        # Keep one bounded request per node and preserve configured ordering.
        # The cluster-owned executor avoids creating three threads on every
        # election/status poll while retaining parallel failure latency.
        statuses = list(
            self._metadata_probe_executor.map(fetch, self.metadata_admin_urls)
        )
        self.last_metadata_statuses = statuses
        return statuses

    def quepaxa_metadata_work_owner_once(self) -> int | None:
        """Identify the live worker from its last committed assignment."""
        return quepaxa_metadata_worker(self.metadata_log_paths, self.metadata_procs)

    def metadata_leader_id_once(self, *, request_timeout_s: float) -> int | None:
        statuses = self.metadata_statuses(request_timeout_s=request_timeout_s)
        return metadata_quorum_leader_id(
            statuses, cluster_size=len(self.metadata_admin_urls)
        )

    def metadata_leader_id(self, *, timeout_s: float) -> int | None:
        def current_leader() -> int | None:
            return self.metadata_leader_id_once(
                request_timeout_s=min(1.0, max(0.05, timeout_s))
            )

        return wait_until(
            current_leader,
            timeout_s=timeout_s,
            interval_s=0.25,
            ready_when=lambda value: value is not None,
        )

    def metadata_work_owner_once(self, *, request_timeout_s: float = 2.0) -> int | None:
        """Return the current zero-based catalog worker, or None during handoff."""
        if self.backend == "quepaxa":
            return self.quepaxa_metadata_work_owner_once()
        leader = self.metadata_leader_id_once(request_timeout_s=request_timeout_s)
        return None if leader is None else leader - 1

    def wait_for_metadata_work_owner(self, *, timeout_s: float = 30.0) -> int:
        """Return the zero-based catalog worker index, including on a live majority."""
        if self.backend == "quepaxa":
            index = wait_until(
                self.quepaxa_metadata_work_owner_once,
                timeout_s=timeout_s,
                ready_when=lambda value: value is not None,
            )
            assert index is not None, self.debug_logs()
            return index
        leader = self.metadata_stable_leader_id(timeout_s=timeout_s)
        assert leader, self.debug_logs()
        return leader - 1

    def wait_for_group_work_owner(
        self,
        session,
        table,
        group,
        *,
        snapshot=None,
        excluded=None,
        catalog=None,
        timeout_s=30.0,
    ):
        """Return a data voter index. A specified catalog may be the surviving voter."""
        if self.data_backend == "raft":
            report = self.wait_for_group_leader(
                group, timeout_s=timeout_s, catalog=catalog, excluded=excluded
            )
            return self.data_node_ids.index(int(report["leader_store_id"]))

        if snapshot is None:
            snapshot = self.metadata_snapshot(
                0 if catalog is None else catalog, request_timeout_s=10
            )

        def owner():
            for voter in range(len(self.data_procs)):
                if voter != excluded and self.acquire_quepaxa_work(
                    session, table, snapshot, group, voter
                ):
                    return voter
            return None

        found = wait_until(
            owner,
            timeout_s=timeout_s,
            ready_when=lambda v: v is not None,
        )
        assert found is not None, self.debug_logs()
        return found

    def group_work_assignment(
        self, session, table, group, snapshot, voter, *, previous=0
    ):
        if self.data_backend == "quepaxa":
            token = self.quepaxa_work_token(session, table, snapshot, group, voter)
            assert token is not None
            # Group, application, incarnation, configuration and worker.
            return token[:64], int.from_bytes(token[64:72], "big")

        node = self.data_node_ids[voter]

        def leader_term():
            observer = self.metadata_leader_id_once(request_timeout_s=1)
            if observer is None:
                return None
            current = self.metadata_snapshot(observer - 1, request_timeout_s=3)
            return next(
                (
                    int(status["raft_term"])
                    for store in current["stores"]
                    if int(store["store_id"]) == node
                    for status in store.get("group_statuses", [])
                    if int(status["group_id"]) == group
                    and status["local_leader"]
                    and int(status["raft_term"]) > previous
                ),
                None,
            )

        term = wait_until(leader_term, timeout_s=10)
        assert term, self.debug_logs()
        return (group, node), term

    def return_group_work_to(self, session, table, group, snapshot, former, successor):
        assert former != successor
        # Return ownership to the author while its work is
        # outstanding. A node-only fence would accept this result.
        for _ in range(6):
            other = self.data_procs[successor]
            other.send_signal(signal.SIGSTOP)
            try:
                # QuePaxa discovery actively attempts a takeover. Give
                # the author the first probe interval and grace period.
                # Otherwise polling in node order repeatedly hands the
                # group to the two lowest IDs when the author is last.
                reclaimed = self.data_backend == "quepaxa" and wait_until(
                    lambda: self.acquire_quepaxa_work(
                        session, table, snapshot, group, former
                    ),
                    timeout_s=5,
                    interval_s=0.25,
                )
                # A real scheduler can win first. Discover that owner
                # and pause it on the next iteration.
                successor = (
                    former
                    if reclaimed
                    else self.wait_for_group_work_owner(
                        session, table, group, snapshot=snapshot, excluded=successor
                    )
                )
            finally:
                other.send_signal(signal.SIGCONT)
            if successor == former:
                break
        assert successor == former, self.debug_logs()
        return successor

    def acquire_quepaxa_work(self, session, table, snapshot, group, voter):
        return (
            self.quepaxa_work_token(session, table, snapshot, group, voter) is not None
        )

    def quepaxa_work_token(self, session, table, snapshot, group, voter):
        node = self.data_node_ids[voter]
        placement = next(
            intent["record"]
            for intent in snapshot["placement_intents"]
            if int(intent["record"]["group_id"]) == group
            and int(intent["record"]["local_node_id"]) == node
        )
        reply = session.post(
            f"{self.data_urls[voter]}/internal/v1/groups/{group}/quepaxa/work-owner",
            headers=internal_service_headers(),
            json={
                "metadata_group": int(snapshot["status"]["metadata_group_id"]),
                "metadata_incarnation": snapshot["status"]["metadata_incarnation"],
                "table_id": self.table_ids[table],
                "node": node,
                "placement_version": int(placement["metadata_version"]),
            },
            timeout=10,
        )
        if reply.status_code == 503 and reply.text == "shard work owner unavailable":
            return None
        assert reply.status_code == 200, (reply.text, self.debug_logs())
        token = bytes(reply.json())
        assert len(token) == 104
        return token

    def wait_for_group_leader(
        self,
        group_id: int,
        *,
        timeout_s: float = 30.0,
        catalog: int | None = None,
        excluded: int | None = None,
    ) -> dict:
        """Wait for the data group's asynchronous report within one deadline."""
        deadline = time.monotonic() + timeout_s
        last = None
        while time.monotonic() < deadline:
            # During an intentional outage the caller supplies a surviving
            # voter. Do not require the killed processes to be up as well.
            if catalog is None:
                self.assert_processes_alive()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            observer = catalog
            if observer is None:
                if self.backend == "quepaxa":
                    observer = self.quepaxa_metadata_work_owner_once()
                else:
                    leader = self.metadata_leader_id_once(
                        request_timeout_s=min(1.0, remaining)
                    )
                    observer = None if leader is None else leader - 1
            remaining = deadline - time.monotonic()
            if observer is not None and remaining > 0:
                try:
                    snapshot = self.metadata_snapshot(
                        observer, request_timeout_s=min(3.0, remaining)
                    )
                except (requests.RequestException, AssertionError) as exc:
                    last = repr(exc)
                else:
                    last = next(
                        (
                            row
                            for row in snapshot["merged_group_statuses"]
                            if int(row["group_id"]) == group_id
                        ),
                        None,
                    )
                    if last is not None and last["leader_known"]:
                        assert int(last["leader_store_id"]) > 0, last
                        if (
                            excluded is None
                            or int(last["leader_store_id"])
                            != self.data_node_ids[excluded]
                        ):
                            return last
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.1, remaining))
        raise AssertionError(
            f"group {group_id} has no reported leader within {timeout_s}s; last={last!r}"
        )

    def metadata_stable_leader_id(
        self,
        *,
        timeout_s: float,
        stable_observations: int = 3,
        interval_s: float = 0.25,
    ) -> int | None:
        last_leader: int | None = None
        observed = 0

        def current_stable_leader() -> int | None:
            nonlocal last_leader, observed
            leader_id = self.metadata_leader_id_once(
                # Poll cadence and per-request latency are independent. A
                # 250ms status deadline was too aggressive under loaded CI and
                # amplified transient scheduler delay into a false outage.
                request_timeout_s=1.0
            )
            if leader_id is None:
                last_leader = None
                observed = 0
                return None
            if leader_id == last_leader:
                observed += 1
            else:
                last_leader = leader_id
                observed = 1
            return leader_id if observed >= stable_observations else None

        return wait_until(
            current_stable_leader,
            timeout_s=timeout_s,
            interval_s=interval_s,
            ready_when=lambda value: value is not None,
        )

    def metadata_leader_public_url(self, *, timeout_s: float = 30.0) -> str:
        leader_id = self.metadata_stable_leader_id(timeout_s=timeout_s)
        if leader_id is None:
            raise AssertionError(
                "metadata leader unavailable; "
                "last_statuses="
                f"{_metadata_status_observations(self.last_metadata_statuses)!r}\n"
                f"{self.debug_logs()}"
            )
        return self.metadata_public_urls[leader_id - 1]

    def restore_url(self, *, timeout_s: float) -> str:
        # Distributed restore jobs live on metadata. The data gateway can
        # produce a backup but has no durable restore job store.
        # Callers supply their own credentials, including for denial tests.
        index = self.wait_for_metadata_work_owner(timeout_s=timeout_s)
        return antfly_public_api_url(
            self.metadata_admin_urls[index], root=ANTFLY_PUBLIC_API_ROOT
        )

    def backup_url(self, *, timeout_s: float) -> str:
        if self.backend == "quepaxa":
            return self.data_api_urls[0]
        return self.metadata_leader_public_url(timeout_s=timeout_s)

    def stop(self, *, test_failed: bool = False) -> None:
        if test_failed and os.environ.get("ANTFLY_E2E_NATIVE_STACKS") == "1":
            stacks = native_stack_dumps(
                (f"{label}-{index}", proc)
                for label, procs in (
                    ("data", self.data_procs),
                    ("metadata", self.metadata_procs),
                )
                for index, proc in enumerate(procs, start=1)
            )
            try:
                (self.root / "native-stacks.log").write_text(stacks, encoding="utf-8")
            except OSError as exc:
                print(f"Unable to preserve native failure stacks: {exc}", flush=True)

        if not self._metadata_probe_executor_shutdown:
            self._metadata_probe_executor.shutdown(wait=True, cancel_futures=True)
            self._metadata_probe_executor_shutdown = True
        from process_lifecycle import stop_processes

        # Data nodes finish before metadata stops. Within each role all nodes
        # are signalled first; listener leases remain held until every exit.
        failures = []
        for attribute in ("data_procs", "metadata_procs"):
            try:
                stop_processes(list(reversed(getattr(self, attribute))))
            except Exception as error:  # noqa: BLE001 - drain both roles before reporting shutdown failures
                failures.append(error)
            else:
                setattr(self, attribute, [])
        if failures:
            # Keep ownership, logs, roots and listener leases for unreaped
            # processes. Still attempt both role stages before reporting.
            maybe_preserve_tempdir(self.tempdir, failed=True)
            raise ExceptionGroup("cluster shutdown failed", failures)
        self.port_reservations.close()

        for handle in [*self.data_log_files, *self.metadata_log_files]:
            if not handle.closed:
                handle.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()


def test_restore_admission_replay_requires_same_key_and_job():
    def reply(status, **body):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    unknown = reply(503, admission_outcome="unknown", idempotency_key="k", job_id="7")
    pending = _restore_admission_job_id(unknown, "k", None)
    assert _restore_admission_job_id(unknown, "k", pending) == "7"
    assert _restore_admission_job_id(reply(202, job_id="7"), "k", pending) == "7"
    with pytest.raises(AssertionError):
        _restore_admission_job_id(unknown, "other", pending)
    with pytest.raises(AssertionError):
        _restore_admission_job_id(reply(503, job_id="7"), "k", pending)
    with pytest.raises(AssertionError):
        _restore_admission_job_id(reply(202, job_id="8"), "k", pending)


def test_work_owner_follows_data_backend_and_ignores_stale_leader_report():
    from types import SimpleNamespace

    # A QuePaxa catalog can place a Raft shard. After losing its owner, the
    # first report can still name that voter. Index zero is a valid successor.
    reports = iter([5, 4])

    def snapshot(index, *, request_timeout_s):
        assert index == 2
        return {
            "merged_group_statuses": [
                {"group_id": 9, "leader_known": True, "leader_store_id": next(reports)}
            ]
        }

    cluster = SimpleNamespace(
        backend="quepaxa",
        data_backend="raft",
        data_node_ids=range(4, 7),
        metadata_snapshot=snapshot,
    )
    cluster.wait_for_group_leader = (
        ThreeByThreeBackupCluster.wait_for_group_leader.__get__(cluster)
    )
    assert (
        ThreeByThreeBackupCluster.wait_for_group_work_owner(
            cluster, None, "example", 9, catalog=2, excluded=1, timeout_s=3
        )
        == 0
    )


def test_quepaxa_metadata_worker_discovery_ignores_stale_assignments(tmp_path):
    from types import SimpleNamespace

    logs = [tmp_path / f"node-{node}.log" for node in range(1, 4)]
    logs[0].write_text("QuePaxa metadata work assigned node=1 generation=2\n")
    logs[1].write_text("QuePaxa metadata work assigned node=2 generation=3\n")
    logs[2].write_text("")
    cluster = SimpleNamespace(
        metadata_log_paths=logs,
        metadata_procs=[SimpleNamespace(poll=lambda: None) for _ in logs],
    )
    observe = ThreeByThreeBackupCluster.quepaxa_metadata_work_owner_once
    assert observe(cluster) == 1

    with logs[1].open("a") as log:
        log.write("QuePaxa metadata work suspended generation=3\n")
    assert observe(cluster) is None

    with logs[1].open("a") as log:
        log.write("QuePaxa metadata work assigned node=2 generation=3\n")
    assert observe(cluster) == 1

    logs[2].write_text("QuePaxa metadata work assigned node=3 generation=4\n")
    assert observe(cluster) == 2
    cluster.metadata_procs[2].poll = lambda: -9
    assert observe(cluster) is None


class PgwireBackupCluster(ThreeByThreeBackupCluster):
    auth_enabled = True

    def __init__(self, binary, pgwire_options, **options):
        self.pgwire_options = pgwire_options
        super().__init__(binary, **options)

    def _write_config(self):
        super()._write_config()
        self.pgwire_ports = self.port_reservations.reserve_many(len(self.data_node_ids))
        self.data_configs = []
        for index, port in enumerate(self.pgwire_ports):
            config = json.loads(self.config_path.read_text())
            config["pgwire"] = {
                "enabled": True,
                "bind_port": port,
                **self.pgwire_options,
            }
            path = self.root / f"pgwire-data-{index}.json"
            path.write_text(json.dumps(config))
            self.data_configs.append(path)

    def _data_listener_ports(self, index):
        return (*super()._data_listener_ports(index), self.pgwire_ports[index])

    def _data_command(self, index):
        command = super()._data_command(index)
        command[command.index("--config") + 1] = str(self.data_configs[index])
        return command


class MetadataPgwireRecoveryCluster(ThreeByThreeBackupCluster):
    """Transactional relation generations are owned by metadata sessions."""

    auth_enabled = True
    enroll_quepaxa_roots = True
    session_limits = None

    def _write_config(self):
        super()._write_config()
        self.pgwire_ports = self.port_reservations.reserve_many(3)
        self.metadata_configs = []
        for index, port in enumerate(self.pgwire_ports):
            config = json.loads(self.config_path.read_bytes())
            config["pgwire"] = dict(enabled=True, bind_host=self.host, bind_port=port)
            if self.session_limits is not None:
                config["transaction_sessions"] = self.session_limits
            path = self.root / f"pgwire-metadata-{index}.json"
            path.write_text(json.dumps(config))
            self.metadata_configs.append(path)

    def _metadata_listener_ports(self, index):
        return (*super()._metadata_listener_ports(index), self.pgwire_ports[index])

    def _metadata_command(self, node_id, *, recover=False):
        command = super()._metadata_command(node_id, recover=recover)
        command[command.index("--config") + 1] = str(self.metadata_configs[node_id - 1])
        return command

    def connect(self, *, startup_deadline=None):
        psycopg = pytest.importorskip("psycopg")
        discovery_s = 30
        if startup_deadline is not None:
            discovery_s = min(discovery_s, startup_deadline - time.monotonic())
            if discovery_s <= 0:
                raise TimeoutError("pgwire discovery exceeded the probe deadline")
        if self.backend == "quepaxa":
            index = wait_until(
                self.quepaxa_metadata_work_owner_once,
                timeout_s=discovery_s,
                ready_when=lambda node: node is not None,
            )
            assert index is not None, self.debug_logs()
        else:
            leader = self.metadata_stable_leader_id(timeout_s=discovery_s)
            assert leader is not None, self.debug_logs()
            index = leader - 1
        timeout = 8
        if startup_deadline is not None:
            # Authentication has a 5s budget. Authenticated settings and
            # owner enrollment then have 30s before ReadyForQuery.
            timeout = min(36, int(startup_deadline - time.monotonic()))
            if timeout < 2:  # libpq's minimum nonzero connect timeout
                raise TimeoutError("pgwire startup exceeded the probe deadline")
        return psycopg.connect(
            host=self.host,
            port=self.pgwire_ports[index],
            dbname="default",
            user="admin",
            password=AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            autocommit=True,
            connect_timeout=timeout,
        )

    def connect_after_recovery(self, *, startup_deadline=None):
        """Reconnect only on a definite startup rejection before any SQL."""
        psycopg = pytest.importorskip("psycopg")
        deadline = (
            startup_deadline if startup_deadline is not None else time.monotonic() + 10
        )
        while True:
            try:
                return self.connect(startup_deadline=startup_deadline)
            except psycopg.OperationalError as exc:
                if not _retryable_pgwire_startup(exc) or time.monotonic() >= deadline:
                    raise
                time.sleep(0.5)


def _retryable_pgwire_startup(exc):
    # libpq can discard startup SQLSTATE. Match only the complete server
    # diagnostic. An unknown outcome, timeout or extra diagnostics must stop.
    lines = str(exc).strip().splitlines()
    if len(lines) != 2 or lines[1] != 'DETAIL:  {"retryable":true}':
        return False
    message = lines[0].rsplit("ERROR:  ", 1)[-1]
    if message == "The database is temporarily unavailable for new connections.":
        return exc.sqlstate in (None, "57P03")
    return (
        message
        == "The database was busy with competing work; the statement was not applied."
        and exc.sqlstate in (None, "55P03")
    )


@pytest.mark.parametrize(
    ("remaining", "timeout"), [(None, 8), (80, 36), (9, 7), (3, None)]
)
def test_recovery_pgwire_budget_includes_owner_discovery(
    monkeypatch, remaining, timeout
):
    from unittest.mock import Mock

    psycopg = pytest.importorskip("psycopg")
    cluster = Mock(backend="quepaxa", pgwire_ports=[1, 2, 3])
    dial = Mock()
    monkeypatch.setattr(psycopg, "connect", dial)
    monkeypatch.setattr(time, "monotonic", Mock(side_effect=[100, 102]))
    discover = Mock(return_value=1)
    monkeypatch.setitem(globals(), "wait_until", discover)
    deadline = 100 + remaining if remaining is not None else None
    if timeout is None:
        with pytest.raises(TimeoutError):
            MetadataPgwireRecoveryCluster.connect(cluster, startup_deadline=deadline)
        dial.assert_not_called()
    else:
        MetadataPgwireRecoveryCluster.connect(cluster, startup_deadline=deadline)
        assert dial.call_count == 1
        assert dial.call_args.kwargs["connect_timeout"] == timeout
        assert dial.call_args.kwargs["port"] == 2
    assert discover.call_args.kwargs["timeout_s"] == min(30, remaining or 30)


@pytest.mark.parametrize(
    "fault",
    [
        "busy",
        "quorum",
        "uncertain",
        "nonretryable",
        "timeout",
        "other",
        "receipt",
        "wrong_state",
    ],
)
def test_recovery_startup_retries_only_definite_contention(monkeypatch, fault):
    from unittest.mock import Mock

    psycopg = pytest.importorskip("psycopg")
    unavailable = "The database is temporarily unavailable for new connections."
    message = {
        "quorum": unavailable,
        "wrong_state": unavailable,
        "receipt": unavailable,
        "uncertain": "The connection enrollment outcome is unknown.",
        "other": "The SQL operation could not be completed.",
    }.get(
        fault,
        "The database was busy with competing work; the statement was not applied.",
    )
    detail = "false" if fault == "nonretryable" else "true"
    suffix = "\ntransaction receipt" if fault == "receipt" else ""
    error = psycopg.OperationalError(
        f'connection failed: ERROR:  {message}\nDETAIL:  {{"retryable":{detail}}}{suffix}'
    )
    if fault == "wrong_state":
        error.sqlstate = "40003"
    connection = object()
    cluster = Mock()
    cluster.connect.side_effect = [error, connection]
    monkeypatch.setattr(time, "sleep", Mock())
    if fault == "timeout":
        monkeypatch.setattr(time, "monotonic", Mock(side_effect=[0, 10]))
    if fault in {"busy", "quorum"}:
        assert (
            MetadataPgwireRecoveryCluster.connect_after_recovery(cluster) is connection
        )
        assert cluster.connect.call_count == 2
    else:
        with pytest.raises(psycopg.OperationalError):
            MetadataPgwireRecoveryCluster.connect_after_recovery(cluster)
        assert cluster.connect.call_count == 1


def _assert_archive_device(mount, *paths):
    assert mount.is_mount()
    _assert_workspace_paths(mount, *paths)


def _assert_workspace_paths(mount, *paths):
    for path in paths:
        resolved = Path(path).resolve(strict=True)
        assert resolved.is_relative_to(mount.resolve()), resolved
        assert resolved.stat().st_dev == mount.stat().st_dev, resolved


def _assert_owner_device(mount, cluster):
    _assert_archive_device(mount, *_owner_paths(cluster))


def _owner_paths(cluster):
    roles = ["PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT"]
    if (
        cluster.backend == "quepaxa"
        or "ANTFLY_RAFT_METADATA_KEYRING" in cluster.process_env
    ):
        roles.append("METADATA")
    return (
        cluster.root,
        *cluster.data_volumes,
        *(
            cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_{role}_KEYRING"]
            for role in roles
        ),
    )


def _secondary_index_profile(mount, cluster):
    backend = cluster.data_backend
    assert backend == cluster.backend
    roles = {"PRIMARY", "DATA", "DATA_SNAPSHOT", "WAL", "METADATA"}
    rings = {
        role: ring
        for role in roles
        if (ring := cluster.process_env.get(f"ANTFLY_{backend.upper()}_{role}_KEYRING"))
    }
    if backend == "raft" and rings.keys() <= {"PRIMARY"}:
        # These two relational cases deliberately omit transfer and WAL rings.
        profile = "directory" if rings else "volume"
        _assert_archive_device(
            mount, cluster.root, *cluster.data_volumes, *rings.values()
        )
    else:
        assert rings.keys() == roles
        _assert_owner_device(mount, cluster)
        profile = {"raft": "transfer", "quepaxa": "replica"}[backend]
    _assert_workspace_paths(
        mount,
        cluster.process_env["TMPDIR"],
        *cluster.voter_primary_keyrings.values(),
        *(
            path
            for voter in cluster.voter_consensus_keyrings.values()
            for path in voter.values()
        ),
    )
    return f"{backend}:{len(cluster.data_node_ids)}:{profile}"


@pytest.fixture
def secondary_index_recovery(request, record_property):
    @contextmanager
    def verify(cluster, mount=None):
        # Indirect clusters already record their volume in fixture teardown.
        indirect = mount is None
        if indirect:
            if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1":
                yield
                return
            mount = request.getfixturevalue("encrypted_owner_workspace")
        profile = _secondary_index_profile(mount, cluster)
        original = tuple(cluster.data_procs)
        assert len(original) == len(cluster.data_node_ids)
        yield
        # Split and merge can rotate through overlapping quorums. Every
        # original voter must have been cold-reopened, even if now offline.
        for before, after in zip(original, cluster.data_procs, strict=True):
            assert before.poll() is not None and before is not after
        assert _secondary_index_profile(mount, cluster) == profile
        _assert_workspace_paths(
            mount,
            *(
                cluster._data_volume(node) / f"data-{node}-replicas"
                for node in cluster.data_node_ids
            ),
        )
        if not indirect:
            record_volume_evidence(request)
        record_property("secondary_index_recovery", profile)

    return verify


def _assert_archive_cluster_device(mount, cluster):
    assert cluster.backend == "quepaxa"
    _assert_owner_device(mount, cluster)


@pytest.fixture
def native_archive_workspace(tmp_path, monkeypatch, request):
    """Optionally isolate source and restored data on separate encrypted disks."""
    if (
        os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1"
        or request.node.callspec.params.get("replace_live") is False
    ):
        yield tmp_path, tmp_path, None
        return

    from encrypted_volumes import encrypted_disk, encrypted_image

    with (
        encrypted_image("native-source") as source,
        encrypted_disk("native-restore") as (target, offline),
    ):
        assert source.stat().st_dev != target.stat().st_dev
        monkeypatch.setenv("TMPDIR", str(source))
        monkeypatch.setattr(tempfile, "tempdir", str(source))

        def verify_recovery(cluster, historical, transport, archived):
            _assert_archive_device(source, historical, transport, archived)
            _assert_archive_cluster_device(target, cluster)
            # Data voters are already stopped. Release every remaining
            # destination handle before taking the whole filesystem offline.
            assert all(p.poll() is not None for p in cluster.data_procs)
            for process in cluster.metadata_procs:
                process.kill()
            for process in cluster.metadata_procs:
                process.wait(timeout=10)
            for log in (*cluster.metadata_log_files, *cluster.data_log_files):
                log.close()
            with offline():
                assert not target.is_mount()
            _assert_archive_cluster_device(target, cluster)
            for logs, paths in (
                (cluster.metadata_log_files, cluster.metadata_log_paths),
                (cluster.data_log_files, cluster.data_log_paths),
            ):
                for i, path in enumerate(paths):
                    logs[i] = path.open("a")
            cluster.restart_crashed_nodes(
                metadata=True, indices=range(len(cluster.metadata_procs))
            )
            record_volume_evidence(request, archive_remount=True)

        yield source, target, verify_recovery


@pytest.fixture
@e2e_resource("antfly_process")
def three_by_three_backup_cluster(
    request: pytest.FixtureRequest,
) -> ThreeByThreeBackupCluster:
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    binaries = {}
    for role, setting in (
        ("metadata_binary", "ANTFLY_E2E_METADATA_BIN"),
        ("data_binary", "ANTFLY_E2E_DATA_BIN"),
        ("cli_binary", "ANTFLY_CLI_BIN"),
    ):
        if configured := os.environ.get(setting):
            path = Path(resolve_binary_path(configured))
            assert path.is_file(), f"{setting} does not point to a binary: {path}"
            binaries[role] = str(path)

    if len(binaries) < 3:
        resolved = Path(binary)
        if resolved.name != "antfly":
            pytest.skip("3x3 E2E requires the antfly binary for unspecified roles")
        if not resolved.exists():
            pytest.skip(f"antfly binary not built for unspecified roles: {resolved}")

    options = getattr(request, "param", None)
    owner_mount = None
    if isinstance(options, dict) and options.get("owner_volume"):
        options = options.copy()
        options.pop("owner_volume")
        if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1":
            owner_mount = request.getfixturevalue("encrypted_owner_workspace")
            options["root_parent"] = owner_mount
    if isinstance(options, dict) and options.get("native_archive"):
        options = options.copy()
        options.pop("native_archive")
        options["root_parent"] = request.getfixturevalue("native_archive_workspace")[0]
    with ExitStack() as stack:
        if isinstance(options, dict):
            options = options.copy()
            if fixture := options.pop("inference_config_fixture", None):
                options["inference_config"] = request.getfixturevalue(fixture)
            if options.pop("shared_document_artifacts", False):
                from test_secrets import TableObjectStorage

                document_artifacts = TableObjectStorage()
                stack.callback(document_artifacts.close)
                options["document_artifacts"] = document_artifacts
        if isinstance(options, dict) and "pgwire" in options:
            cluster = PgwireBackupCluster(
                binary, options.pop("pgwire"), **binaries, **options
            )
        elif isinstance(options, dict) and "backend" in options:
            cluster = ThreeByThreeBackupCluster(binary, **binaries, **options)
        else:
            cluster = ThreeByThreeBackupCluster(
                binary, online_merge_enabled=options, **binaries
            )
        try:
            if cluster.quorum_ranked_sql:
                # Establish the capability while every voter is live. Recovery
                # must reopen this exact activation without a second enrollment.
                state = _ranked_control(cluster, "status")
                assert state["epoch"] == 0 and not state["active"]
                assert _ranked_control(cluster, "activate", state["epoch"])["active"]
            if owner_mount is not None:
                _assert_owner_device(owner_mount, cluster)
            yield cluster
            if owner_mount is not None:
                _assert_owner_device(owner_mount, cluster)
                record_volume_evidence(request)
        finally:
            report = getattr(request.node, "rep_call", None)
            cluster.stop(test_failed=bool(report and report.failed))


def test_table_backup_restore_round_trip(backup_api):
    table_name = f"backup_restore_{time.time_ns()}"
    backup_id = f"backup-{time.time_ns()}"

    created = backup_api.create_table(
        table_name, num_shards=1, description="backup restore docs"
    )
    assert created["name"] == table_name
    assert "full_text_index_v0" in created["indexes"]

    docs = {
        "doc:db": {
            "title": "Distributed Databases",
            "content": "Distributed databases replicate state across nodes and coordinate writes with consensus.",
        },
        "doc:vector": {
            "title": "Vector Search",
            "content": "Vector search uses embeddings to retrieve semantically similar documents.",
        },
        "doc:raft": {
            "title": "Raft Consensus",
            "content": "Raft coordinates leaders and followers to keep replicated logs consistent.",
        },
    }
    batch = backup_api.batch_write(table_name, inserts=docs, sync_level="full_text")
    assert batch["inserted"] == len(docs)
    assert wait_until(
        lambda: _top_hit(backup_api, table_name, "distributed consensus", "doc:db"),
        timeout_s=60.0,
        interval_s=1.0,
    )

    with tempfile.TemporaryDirectory(prefix="antfly-backup-") as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.backup_table(
            table_name, backup_id=backup_id, location=location
        )
        assert backup["backup"] == "successful"

        deleted = backup_api.delete_table(table_name)
        assert deleted == {}

        _wait_until_table_absent(backup_api, table_name, timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(
            backup_api, table_name, "doc:db", timeout_s=10.0, interval_s=0.5
        )

        restore = backup_api.restore_table(
            table_name, backup_id=backup_id, location=location
        )
        assert restore == {"restore": "triggered"}

        restored_doc = wait_until(
            lambda: _lookup_doc(backup_api, table_name, "doc:db"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert restored_doc is not None, "restored document did not reappear"
        assert restored_doc["title"] == "Distributed Databases"
        assert "consensus" in restored_doc["content"]
        assert wait_until(
            lambda: _top_hit(backup_api, table_name, "distributed consensus", "doc:db"),
            timeout_s=60.0,
            interval_s=1.0,
        )


def test_portable_restore_reconciles_multiple_indexed_producers(backup_api, tmp_path):
    table = f"backup_indexed_producers_{time.time_ns()}"
    backup_api.create_table(table, num_shards=1)
    for name, field in (("head", "title"), ("parts", "body")):
        backup_api.put(
            f"/tables/{table}/artifacts/{name}/enrichment",
            {
                "kind": "chunk",
                "field": field,
                "chunk_size": 64,
                "full_text_index": True,
            },
        )
        index = f"{name}_ft"
        backup_api.create_index(
            table,
            index,
            {"type": "full_text", "field": "text", "sources": [{"artifact": name}]},
        )
        backup_api.wait_index_ready(
            table, index, timeout_s=30, interval_s=0.25, until="complete"
        )

    def chunks():
        return backup_api.get(
            f"/tables/{table}/documents/source?fields=_chunks&artifact_view=seed"
        )["_chunks"]

    # Deliberately split a short input the configured chunker would keep whole.
    doc = {"title": "Subject", "body": "abcdefghijklmno"}
    parts = [
        {"_chunk_id": 0, "_content": "abcdef", "_start_char": 0, "_end_char": 6},
        {"_chunk_id": 1, "_content": "ghijklmno", "_start_char": 6, "_end_char": 15},
    ]
    backup_api.batch_write(
        table,
        inserts={"source": {**doc, "_chunks": {"parts": parts}}},
        sync_level="full_index",
    )
    assert chunks()["parts"] == parts
    location = _file_location(tmp_path)
    backup_api.backup_table(
        table, backup_id="producers", location=location, backup_format="portable"
    )
    backup_api.delete_table(table)
    _wait_until_table_absent(backup_api, table, timeout_s=10, interval_s=0.5)
    backup_api.restore_table(table, backup_id="producers", location=location)
    assert wait_until(
        lambda: _lookup_doc(backup_api, table, "source"), timeout_s=30, interval_s=0.5
    ), backup_api.debug_logs()
    assert chunks()["parts"] == parts
    backup_api.batch_write(
        table, inserts={"source": {**doc, "tag": "edited"}}, sync_level="full_index"
    )
    assert chunks()["parts"] == parts


@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_table_backup_restore_round_trip_managed_chunked_semantic(
    backup_api, rate_limited_openai_embedder, backup_format: str
):
    table_name = f"backup_{backup_format}_chunked_semantic_{time.time_ns()}"
    backup_id = f"backup-{backup_format}-chunked-semantic-{time.time_ns()}"

    created = backup_api.create_table(
        table_name, num_shards=1, description="chunked semantic backup docs"
    )
    assert created["name"] == table_name
    rate_limited_openai_embedder.allow_all_requests()

    assert_created_index(
        backup_api.create_index(
            table_name,
            "semantic_chunked_idx",
            {
                "name": "semantic_chunked_idx",
                "type": "embeddings",
                "field": "content",
                "dimension": 3,
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": rate_limited_openai_embedder.url,
                },
                "chunker": {
                    "provider": "antfly",
                    "model": "fixed-bert-tokenizer",
                    "store_chunks": True,
                    "text": {
                        "target_tokens": 4,
                        "overlap_tokens": 1,
                        "separator": " ",
                    },
                },
            },
        ),
        "semantic_chunked_idx",
        "embeddings",
    )

    backup_api.wait_index_ready(
        table_name,
        "semantic_chunked_idx",
        timeout_s=30.0,
        interval_s=0.5,
        until="complete",
    )

    batch = backup_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "Alpha backup",
                "content": "alpha body alpha body alpha body alpha body alpha tail",
            },
            "doc:b": {
                "title": "Beta backup",
                "content": "beta body beta body beta body beta tail",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 2

    before_scan = wait_until(
        lambda: _chunked_doc(
            backup_api, table_name, "doc:a", "semantic_chunked_idx_chunks"
        ),
        timeout_s=60.0,
        interval_s=1.0,
    )
    assert before_scan is not None

    assert wait_until(
        lambda: _semantic_top_hit(
            backup_api, table_name, "alpha concept", "semantic_chunked_idx", "doc:a"
        ),
        timeout_s=120.0,
        interval_s=1.0,
    )

    before_chunks = before_scan[0]["_chunks"]["semantic_chunked_idx_chunks"]
    assert len(before_chunks) >= 2
    before_status = backup_api.wait_index_ready(
        table_name,
        "semantic_chunked_idx",
        timeout_s=60.0,
        interval_s=0.5,
        until="complete",
        require_query_fresh=True,
    )
    before_readiness_incarnation = before_status["incarnation"]
    before_coverage = {
        key: before_status["coverage"][key]
        for key in (
            "config_fingerprint",
            "source_total",
            "covered",
            "produced",
            "complete",
            "healthy",
        )
    }
    before_counts = {
        key: before_status[key]
        for key in ("total_indexed", "doc_count", "query_visible_doc_count")
    }

    with tempfile.TemporaryDirectory(
        prefix="antfly-backup-chunked-semantic-"
    ) as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.backup_table(
            table_name,
            backup_id=backup_id,
            location=location,
            backup_format=backup_format,
        )
        assert backup["backup"] == "successful"
        if backup_format == "native":
            rate_limited_openai_embedder.deny_requests()
        embedder_before_restore = rate_limited_openai_embedder.stats()

        deleted = backup_api.delete_table(table_name)
        assert deleted == {}

        _wait_until_table_absent(backup_api, table_name, timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(
            backup_api, table_name, "doc:a", timeout_s=10.0, interval_s=0.5
        )

        restore = backup_api.restore_table(
            table_name, backup_id=backup_id, location=location
        )
        assert restore == {"restore": "triggered"}

        restored_doc = wait_until(
            lambda: _lookup_doc(backup_api, table_name, "doc:a"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert restored_doc is not None
        assert restored_doc["title"] == "Alpha backup"

        after_status = backup_api.wait_index_ready(
            table_name,
            "semantic_chunked_idx",
            timeout_s=180.0,
            interval_s=1.0,
            until="complete",
            require_query_fresh=True,
        )
        if backup_format == "native":
            assert after_status["incarnation"] == before_readiness_incarnation
            assert {
                key: after_status["coverage"].get(key) for key in before_coverage
            } == before_coverage
            assert {
                key: after_status.get(key) for key in before_counts
            } == before_counts

            semantic_after = _dense_top_hit(
                backup_api,
                table_name,
                [1.0, 0.0, 0.0],
                "semantic_chunked_idx",
                "doc:a",
            )
            assert semantic_after is not None, {
                "status": after_status,
                "logs": backup_api.debug_logs(),
            }
            assert rate_limited_openai_embedder.stats() == embedder_before_restore
        else:
            semantic_after = wait_until(
                lambda: _semantic_top_hit(
                    backup_api,
                    table_name,
                    "alpha concept",
                    "semantic_chunked_idx",
                    "doc:a",
                ),
                timeout_s=120.0,
                interval_s=1.0,
            )
            if semantic_after is None:
                after_query = backup_api.query_table(
                    table_name,
                    {
                        "semantic_search": "alpha concept",
                        "indexes": ["semantic_chunked_idx"],
                        "hierarchy": {"group_by": {"level": "source"}},
                        "limit": 5,
                        "fields": ["title", "_chunks", "_embeddings"],
                    },
                )
                raise AssertionError(
                    "portable semantic restore query did not recover; "
                    f"status={after_status}, query={after_query}, "
                    f"logs={backup_api.debug_logs()}"
                )

        after_scan = wait_until(
            lambda: _chunked_doc(
                backup_api, table_name, "doc:a", "semantic_chunked_idx_chunks"
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert after_scan is not None
        assert after_scan[0]["title"] == "Alpha backup"
        after_chunks = after_scan[0]["_chunks"]["semantic_chunked_idx_chunks"]
        assert len(after_chunks) >= 2


def test_cluster_backup_restore_round_trip(backup_api):
    table_a = f"cluster_backup_a_{time.time_ns()}"
    table_b = f"cluster_backup_b_{time.time_ns()}"
    backup_id = f"cluster-backup-{time.time_ns()}"

    for table_name, title in (
        (table_a, "Cluster Backup Alpha"),
        (table_b, "Cluster Backup Beta"),
    ):
        created = backup_api.create_table(
            table_name, num_shards=1, description=f"{table_name} docs"
        )
        assert created["name"] == table_name
        batch = backup_api.batch_write(
            table_name,
            inserts={
                "doc:1": {
                    "title": title,
                    "content": f"{title} survives backup and restore.",
                }
            },
            sync_level="full_text",
        )
        assert batch["inserted"] == 1
        assert wait_until(
            lambda tn=table_name, title=title, doc_id="doc:1": _top_hit(
                backup_api, tn, title.lower(), doc_id
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

    with tempfile.TemporaryDirectory(prefix="antfly-cluster-backup-") as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.cluster_backup(backup_id=backup_id, location=location)
        assert backup["backup_id"] == backup_id
        assert backup["status"] == "completed"
        assert {table["name"] for table in backup["tables"]} == {table_a, table_b}

        listed = backup_api.list_backups(location=location)
        backups = listed["backups"]
        matched = [item for item in backups if item["backup_id"] == backup_id]
        assert len(matched) == 1
        assert set(matched[0]["tables"]) == {table_a, table_b}

        backup_api.delete_table(table_a)
        backup_api.delete_table(table_b)
        _wait_until_table_absent(backup_api, table_a, timeout_s=10.0, interval_s=0.5)
        _wait_until_table_absent(backup_api, table_b, timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(backup_api, table_a, "doc:1", timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(backup_api, table_b, "doc:1", timeout_s=10.0, interval_s=0.5)

        restore = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            restore_mode="fail_if_exists",
        )
        assert restore["status"] == "completed"
        assert restore["committed_table_count"] == 2
        assert restore["triggered_table_count"] == 0
        assert restore["skipped_table_count"] == 0
        assert restore["failed_table_count"] == 0

        for table_name, expected_title in (
            (table_a, "Cluster Backup Alpha"),
            (table_b, "Cluster Backup Beta"),
        ):
            restored_doc = wait_until(
                lambda tn=table_name: _lookup_doc(backup_api, tn, "doc:1"),
                timeout_s=60.0,
                interval_s=1.0,
            )
            assert restored_doc is not None
            assert restored_doc["title"] == expected_title


@pytest.mark.parametrize("three_by_three_backup_cluster", [False], indirect=True)
def test_three_by_three_online_merge_explicitly_disabled(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_online_document_merge(three_by_three_backup_cluster, expect_online=False)


def _seed_online_merge_setup_docs(cluster, session, table_name, documents):
    # Initial corpus construction is not the transaction under test. Bound
    # its per-request UNIQUE/FK planning and routed ReadIndex fanout instead of
    # repeatedly restarting one large prepare when placement is converging.
    # Faulted retained-tail writes below intentionally remain atomic batches.
    batch = {}
    for key, value in documents.items():
        batch[key] = value
        if len(batch) == 8:
            _seed_cluster_docs_when_writable(cluster, session, table_name, batch)
            batch = {}
    if batch:
        _seed_cluster_docs_when_writable(cluster, session, table_name, batch)


@pytest.mark.parametrize(
    "code,status,offline_data",
    [
        ("transaction_precommit_read_unavailable", None, ()),
        ("transaction_precommit_aborted", None, ()),
        ("transaction_precommit_aborted", "aborted", (0,)),
        ("constraint_activation_pending", None, ()),
    ],
)
def test_setup_batch_retries_explicit_precommit_rejection(
    monkeypatch, code, status, offline_data
):
    from types import SimpleNamespace

    unavailable = requests.Response()
    unavailable.status_code = 503
    unavailable._content = json.dumps(
        {"code": code, "status": status, "retryable": True, "retry_after_ms": 100}
    ).encode()
    success = requests.Response()
    success.status_code = 200
    success._content = b'{"inserted":1}'
    responses = iter((unavailable, success))
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs["json"]))
        return next(responses)

    monkeypatch.setattr(time, "sleep", lambda _: None)
    health_checks = []
    cluster = SimpleNamespace(
        assert_processes_alive=lambda **options: health_checks.append(options),
        data_api_urls=["http://first", "http://second"],
    )
    result = _batch_cluster_docs_when_writable(
        cluster,
        SimpleNamespace(post=post),
        "rows",
        inserts={"a": {"value": 1}},
        offline_data=offline_data,
    )
    assert result == {"inserted": 1}
    assert len(calls) == 2 and calls[0] == calls[1]
    host = "second" if 0 in offline_data else "first"
    assert calls[0][0] == f"http://{host}/tables/rows/batch"
    assert health_checks == (
        [{"offline_data": offline_data}] * 2 if offline_data else [{}] * 2
    )


def test_setup_batch_preserves_identity_after_split_conflict():
    from types import SimpleNamespace

    responses = iter(
        ((409, b"batch transaction conflicted"), (201, b'{"status":"committed"}'))
    )
    calls = []

    def post(url, *, headers, json, timeout):
        calls.append((url, headers, json))
        response = requests.Response()
        response.status_code, response._content = next(responses)
        return response

    result = _batch_cluster_docs_when_writable(
        SimpleNamespace(
            assert_processes_alive=lambda: None, data_api_urls=["http://fixture"]
        ),
        SimpleNamespace(post=post),
        "rows",
        inserts={"a": {"value": 1}},
        idempotency_key="7:before-serial-drain",
    )
    assert result == {"status": "committed"}
    assert len(calls) == 2 and calls[0] == calls[1]
    assert calls[0][1] == {"Idempotency-Key": "7:before-serial-drain"}


@pytest.mark.parametrize(
    "changes",
    [
        {"code": "transaction_outcome_unknown"},
        {"code": "constraint_violation"},
        {"code": []},
        {"code": {}},
        {"retryable": False},
        {"status": "committed_pending"},
        {"transaction_id": "opaque"},
        {"retry_after_ms": True},
    ],
)
def test_setup_batch_does_not_retry_ambiguous_outcomes(changes):
    from types import SimpleNamespace

    response = requests.Response()
    response.status_code = 503
    response.request = requests.Request(
        "POST", "http://fixture/tables/rows/batch"
    ).prepare()
    response._content = json.dumps(
        {"code": "transaction_precommit_read_unavailable", "retryable": True, **changes}
    ).encode()
    calls = []

    def post(*args, **kwargs):
        calls.append(args)
        return response

    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
        debug_logs=lambda: "fixture logs",
    )
    with pytest.raises(AssertionError, match="POST .* failed"):
        _batch_cluster_docs_when_writable(
            cluster,
            SimpleNamespace(post=post),
            "rows",
            inserts={"a": {}},
            timeout_s=0.05,
        )
    assert len(calls) == 1


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_store_root_enrollment_pins_catalog_before_signing(backend):
    from unittest.mock import Mock

    cluster = Mock(
        backend=backend,
        catalog_incarnation=None if backend == "raft" else "approved",
        assert_processes_alive=Mock(),
        data_node_ids=[4],
        auth_enabled=False,
        metadata_auth_enabled=False,
    )
    cluster.metadata_stable_leader_id.return_value = 1
    response = requests.Response()
    response.status_code = 200
    response._content = b'{"status":{"metadata_incarnation":"approved"}}'
    cluster.metadata_snapshot_response.return_value = response
    ThreeByThreeBackupCluster._enroll_store_roots(cluster)
    assert cluster.catalog_incarnation == "approved"
    response._content = b'{"status":{"metadata_incarnation":"replacement"}}'
    with pytest.raises(AssertionError, match="catalog incarnation changed"):
        ThreeByThreeBackupCluster._enroll_store_roots(cluster, nodes=[5])
    assert cluster.catalog_incarnation == "approved"
    cluster._store_root_proof.assert_called_once_with(4, "approved")
    cluster._enroll_root_internally.assert_called_once()


@pytest.mark.parametrize("outcome", ["confirmed", "wrong_key", "forbidden"])
def test_quepaxa_enrollment_observes_other_gateways_without_resubmitting(
    monkeypatch, outcome
):
    from unittest.mock import Mock

    identity = dict(metadata_incarnation="approved", node_id=4, pq_key_id="aa" * 32)
    proof = dict(identity=identity, signature="signed")
    cluster = Mock(
        backend="quepaxa",
        catalog_incarnation="approved",
        data_node_ids=[4],
        auth_enabled=True,
        assert_processes_alive=Mock(),
        data_api_urls=["http://one", "http://two", "http://three"],
    )
    cluster._store_root_proof.return_value = proof

    def response(code, body):
        reply = requests.Response()
        reply.status_code = code
        reply._content = json.dumps(body).encode()
        return reply

    cluster.metadata_snapshot_response.return_value = response(
        200, dict(status=dict(metadata_incarnation="approved"))
    )
    observed = (
        dict(identity, pq_key_id="bb" * 32) if outcome == "wrong_key" else identity
    )
    post = Mock(
        side_effect=[
            requests.Timeout(),
            requests.ConnectionError(),
            response(403 if outcome == "forbidden" else 200, observed),
        ]
    )
    monkeypatch.setattr(requests, "post", post)
    if outcome == "confirmed":
        ThreeByThreeBackupCluster._enroll_store_roots(cluster)
    else:
        with pytest.raises(AssertionError):
            ThreeByThreeBackupCluster._enroll_store_roots(cluster)
    assert [(call.args[0], call.kwargs["json"]) for call in post.call_args_list] == [
        ("http://one/store-roots/enroll", proof),
        ("http://two/store-roots/enrollment-status", identity),
        ("http://three/store-roots/enrollment-status", identity),
    ]
    cluster._store_root_proof.assert_called_once_with(4, "approved")


@pytest.mark.parametrize("status", [200, 403])
def test_store_root_enrollment_retries_only_snapshot_availability(monkeypatch, status):
    from unittest.mock import Mock

    def reply(code):
        result = requests.Response()
        result.status_code = code
        result._content = b'{"status":{"metadata_incarnation":"42"}}'
        result.request = requests.Request("POST", "http://fixture/").prepare()
        return result

    cluster = Mock(
        backend="quepaxa",
        catalog_incarnation="42",
        data_node_ids=[4],
        data_volumes=["owner"],
        cli_binary="antfly",
        assert_processes_alive=lambda: None,
    )
    cluster.metadata_snapshot_response.side_effect = [
        requests.Timeout(),
        reply(503),
        reply(status),
    ]
    cluster.auth_enabled = False
    cluster._store_root_proof.side_effect = lambda node, incarnation: _store_root_proof(
        cluster.cli_binary, "owner", node, incarnation
    )
    proof = Mock()
    monkeypatch.setitem(globals(), "_store_root_proof", proof)
    if status == 403:
        with pytest.raises(AssertionError, match="POST .* failed"):
            ThreeByThreeBackupCluster._enroll_store_roots(cluster)
        proof.assert_not_called()
        cluster._enroll_root_internally.assert_not_called()
    else:
        ThreeByThreeBackupCluster._enroll_store_roots(cluster)
        proof.assert_called_once_with("antfly", "owner", 4, "42")
        cluster._enroll_root_internally.assert_called_once_with(proof.return_value)


@pytest.mark.parametrize(
    "status,code,retry",
    [
        (503, "backup_decoder_unavailable", True),
        (500, "backup_decoder_unavailable", False),
        (503, "backup_outcome_ambiguous", False),
        (503, "backup_failed", False),
    ],
)
def test_native_archive_retries_only_rejected_preparation(status, code, retry):
    from types import SimpleNamespace
    from unittest.mock import Mock

    def response(status, body):
        result = requests.Response()
        result.status_code = status
        result.request = requests.Request("POST", "http://fixture/backup").prepare()
        result._content = json.dumps(body).encode()
        return result

    cluster = SimpleNamespace(
        backup_url=lambda timeout_s: "http://fixture",
        metadata_log_paths=[],
        data_log_paths=[],
    )
    session = Mock()
    payload = {"backup_id": "original", "format": "native"}
    session.post.side_effect = [
        response(status, {"code": code}),
        response(200, payload),
    ]
    if retry:
        assert _create_native_archive(cluster, session, payload) == payload
        assert session.post.call_count == 2
        assert session.post.call_args_list[0] == session.post.call_args_list[1]
    else:
        with pytest.raises(AssertionError, match="POST .* failed"):
            _create_native_archive(cluster, session, payload)
        assert session.post.call_count == 1


@pytest.mark.parametrize(
    "status,body,missing",
    [
        (409, b"write outcome unknown", False),
        (500, b'{"error":"Timeout","message":"batch failed"}', False),
        (500, b'{"error":"Timeout","message":"batch failed"}', True),
    ],
)
def test_setup_batch_observes_ambiguous_write_without_replaying(
    monkeypatch, status, body, missing
):
    from types import SimpleNamespace

    docs = {"a": {"value": 1}, "b": {"value": 2}}
    response = requests.Response()
    response.status_code = status
    response._content = body
    posts = []
    reads = []

    def post(url, **kwargs):
        posts.append((url, kwargs["json"]))
        return response

    def lookup(_session, base, _table, key, **_kwargs):
        reads.append((base, key))
        return None if missing else docs[key]

    monkeypatch.setitem(globals(), "_lookup_doc_from_url", lookup)
    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
        debug_logs=lambda: "fixture logs",
    )

    def batch():
        return _batch_cluster_docs_when_writable(
            cluster,
            SimpleNamespace(post=post),
            "rows",
            inserts=docs,
            api_url="http://leader",
            timeout_s=0.25 if missing else 30,
        )

    if missing:
        with pytest.raises(AssertionError, match="did not expose every expected"):
            batch()
        assert reads and all(read == ("http://leader", "a") for read in reads)
    else:
        assert batch() is None
        assert reads == [("http://leader", key) for key in docs]
    assert posts == [
        ("http://leader/tables/rows/batch", {"sync_level": "write", "inserts": docs})
    ]


def test_setup_batch_observes_tenant_keys_as_single_path_segments():
    from types import SimpleNamespace
    from unittest.mock import Mock

    pending = requests.Response()
    pending.status_code = 409
    pending._content = b"write outcome unknown"
    session = Mock()
    session.post.return_value = pending
    session.get.side_effect = [
        Mock(status_code=200, json=lambda: {"value": 1}),
        Mock(status_code=404),
    ]
    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
        debug_logs=lambda: "fixture logs",
    )
    assert (
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            "rows",
            inserts={"t/dDA/YQ": {"value": 1}},
            deletes=("t/dDA/Yg",),
        )
        is None
    )
    session.post.assert_called_once()
    assert [c.args[0] for c in session.get.call_args_list] == [
        "http://fixture/tables/rows/documents/t%2FdDA%2FYQ",
        "http://fixture/tables/rows/documents/t%2FdDA%2FYg",
    ]


def test_setup_batch_uncertain_outcome_requires_one_complete_pass(monkeypatch):
    from types import SimpleNamespace

    clock = [0.0]
    monkeypatch.setitem(globals(), "time", SimpleNamespace(monotonic=lambda: clock[0]))
    docs = {"a": {"value": 1}, "b": {"value": 2}}
    calls = []

    def post(url, **kwargs):
        calls.append("post")
        assert kwargs["timeout"] == 30
        clock[0] = 30.0
        return SimpleNamespace(status_code=409, text="write outcome unknown")

    def lookup(_session, _base, _table, key, *, timeout_s, consistency):
        assert consistency == "read_index"
        calls.append(key)
        assert timeout_s == 10
        if key == "a" and calls.count(key) == 2:
            return {"value": 3}
        return docs[key]

    def get(url, **kwargs):
        assert kwargs["params"] == {"consistency": "read_index"}
        calls.append("delete check")
        return SimpleNamespace(
            status_code=503 if calls.count("delete check") == 1 else 404
        )

    monkeypatch.setitem(globals(), "_lookup_doc_from_url", lookup)
    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
        debug_logs=lambda: "fixture logs",
    )
    assert (
        _batch_cluster_docs_when_writable(
            cluster,
            SimpleNamespace(post=post, get=get),
            "rows",
            inserts=docs,
            deletes=("c",),
            observation_timeout_s=90,
        )
        is None
    )
    assert calls == ["post", "a", "b", "delete check", "a", "a", "b", "delete check"]


@pytest.mark.parametrize(
    "outcome,applied",
    [
        ("not-applied-v1", False),
        ("unknown-v1", True),
        ("unknown-v1", False),
        ("timeout", False),
        ("wrong-pq-key", True),
    ],
)
def test_setup_root_enrollment_recovers_exact_identity(monkeypatch, outcome, applied):
    from types import SimpleNamespace

    proof = {
        "identity": {
            "metadata_incarnation": "e" * 32,
            "node_id": 8,
            "store_id": 8,
            "root_incarnation": "317",
            "public_key": "aa" * 32,
            "pq_key_id": "cc" * 32,
        },
        "signature": "bb" * 64,
        "mldsa87": {"public_key": "dd" * 2592, "signature": "ee" * 4627},
    }
    identity = dict(
        proof["identity"],
        root_incarnation=317,
        public_key=[0xAA] * 32,
        pq_key_id=[0xCC] * 32,
    )
    expected = dict(proof, identity=identity, signature=[0xBB] * 64)
    submissions = []
    observations = []

    def post(url, *, data, **_):
        nonlocal applied
        request = json.loads(data)
        response = requests.Response()
        if "store_root_enroll" in request:
            assert request["store_root_enroll"] == expected
            submissions.append(url)
            if len(submissions) == 1:
                if outcome == "timeout":
                    raise requests.Timeout()
                response.status_code = 503
                response.headers["X-Antfly-Raft-Mutation-Outcome"] = (
                    "unknown-v1" if outcome == "wrong-pq-key" else outcome
                )
                return response
            applied = True
        else:
            assert request == {"store_root_enrollment_status": identity}
            observations.append(url)
        response.status_code = 200 if applied else 404
        actual = (
            dict(identity, pq_key_id=[0xFF] * 32)
            if outcome == "wrong-pq-key"
            else identity
        )
        response._content = json.dumps(actual).encode()
        return response

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setitem(globals(), "internal_service_headers", dict)
    monkeypatch.setitem(globals(), "setting_authority_header", lambda *_: {})
    monkeypatch.setitem(globals(), "wait_until", lambda observation, **_: observation())
    cluster = SimpleNamespace(
        backend="quepaxa",
        metadata_admin_urls=["http://first", "http://second", "http://third"],
        debug_logs=lambda: "not confirmed",
    )

    enroll = ThreeByThreeBackupCluster._enroll_root_internally
    if outcome == "wrong-pq-key" or (not applied and outcome != "not-applied-v1"):
        with pytest.raises(AssertionError):
            enroll(cluster, proof)
        assert len(submissions) == 1
        assert observations
    else:
        enroll(cluster, proof)
        assert len(submissions) == (2 if outcome == "not-applied-v1" else 1)
        assert len(set(submissions)) == len(submissions)
        assert len(set(observations)) == 3
    assert proof["identity"]["pq_key_id"] == "cc" * 32
    assert proof["signature"] == "bb" * 64


@pytest.mark.parametrize(
    "body",
    [
        b"write outcome unknown",
        b'{"code":"transaction_outcome_unknown","retryable":false}',
    ],
)
def test_setup_batch_observes_unknown_outcomes_without_replaying(body):
    from types import SimpleNamespace

    calls = []

    def post(url, **_):
        calls.append(("POST", url))
        response = requests.Response()
        response.status_code = 409
        response._content = body
        return response

    def get(url, *, params, **_):
        assert params == {"consistency": "read_index"}
        calls.append(("GET", url))
        response = requests.Response()
        response.status_code = 200 if url.endswith("/inserted") else 404
        response._content = b'{"value":1}'
        return response

    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
    )
    assert (
        _batch_cluster_docs_when_writable(
            cluster,
            SimpleNamespace(post=post, get=get),
            "rows",
            inserts={"inserted": {"value": 1}},
            deletes=("deleted",),
        )
        is None
    )
    assert calls == [
        ("POST", "http://fixture/tables/rows/batch"),
        ("GET", "http://fixture/tables/rows/documents/inserted"),
        ("GET", "http://fixture/tables/rows/documents/deleted"),
    ]


@pytest.mark.parametrize("count", [0, 1, 8, 9, 35, 36])
def test_online_merge_setup_batches_preserve_complete_corpus(monkeypatch, count):
    documents = {f"key:{i}": {"id": i} for i in range(count)}
    calls = []

    def seed(cluster, session, table, batch):
        assert (cluster, session, table) == ("cluster", "session", "rows")
        calls.append(batch)

    monkeypatch.setitem(globals(), "_seed_cluster_docs_when_writable", seed)
    _seed_online_merge_setup_docs("cluster", "session", "rows", documents)
    assert all(1 <= len(batch) <= 8 for batch in calls)
    assert [item for batch in calls for item in batch.items()] == list(
        documents.items()
    )
    assert len(calls) == (count + 7) // 8


def test_online_merge_setup_batches_stop_on_ambiguous_failure(monkeypatch):
    calls = []

    def seed(_cluster, _session, _table, batch):
        calls.append(batch)
        raise AssertionError("transaction outcome unknown")

    monkeypatch.setitem(globals(), "_seed_cluster_docs_when_writable", seed)
    with pytest.raises(AssertionError, match="transaction outcome unknown"):
        _seed_online_merge_setup_docs(
            None, None, "rows", {f"key:{i}": {"id": i} for i in range(36)}
        )
    assert len(calls) == 1
    assert len(calls[0]) == 8


def _admit_metadata_transition(
    submit, observe, *, timeout_s=30, clock=time.monotonic, sleep=time.sleep
):
    """After uncertain submission, observe durable identity without resubmitting."""
    deadline = clock() + timeout_s
    observation_only = False
    last = None
    while (remaining := deadline - clock()) > 0:
        if observation_only:
            try:
                if observe(remaining):
                    assert clock() <= deadline, (
                        "metadata transition observation exceeded its deadline"
                    )
                    return
            except (requests.Timeout, requests.ConnectionError) as error:
                last = str(error)
        else:
            try:
                response = submit(remaining)
            except (requests.Timeout, requests.ConnectionError) as error:
                observation_only = True
                last = str(error)
                continue
            last = (response.status_code, dict(response.headers), response.text)
            if response.status_code == 202:
                assert clock() <= deadline, (
                    "metadata transition submission exceeded its deadline"
                )
                return
            outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            not_admitted = (
                response.headers.get(
                    "X-Antfly-Metadata-Mutation-Not-Admitted", ""
                ).lower()
                == "true"
            )
            if (
                response.status_code == 503
                and outcome == "unknown-v1"
                and not not_admitted
            ):
                observation_only = True
                continue
            assert response.status_code == 503 and (
                outcome == "not-applied-v1"
                or (outcome == "not-proposed-v1" and not_admitted)
            ), last
        sleep(min(0.1, max(0, deadline - clock())))
    raise AssertionError(f"metadata transition admission deadline exceeded: {last}")


def _exercise_online_document_merge(
    cluster,
    *,
    restore_before_merge=False,
    after_accept=None,
    before_merge=None,
    expect_online=True,
    expected_online_version=None,
    expect_quepaxa_ineligible=False,
    reverse_merge=False,
    first_merge_range=0,
    table_name=None,
    schema=None,
    indexes=None,
    documents=None,
    timings=None,
    request_headers=None,
    offline_data_after_accept: tuple[int, ...] = (),
) -> str:
    if expect_quepaxa_ineligible:
        assert cluster.backend == "quepaxa" and not expect_online
        assert not restore_before_merge and after_accept is None
    table_name = table_name or f"online_merge_{time.time_ns()}"
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json", "Connection": "close"})
    if request_headers is not None:
        session.headers.update(request_headers)
    table_config = {
        "num_shards": 3,
        "description": "online merge admission and receiver receipts",
    }
    if schema is not None:
        table_config["schema"] = schema
    if indexes is not None:
        table_config["indexes"] = indexes
    if restore_before_merge:
        table_name, _ = _three_by_three_cluster_backup_restore(cluster, session=session)
    else:
        _create_full_roster_table(
            cluster,
            session,
            table_name,
            table_config,
        )
    if timings:
        timings.mark("parent.create")
    assert wait_until(
        lambda: cluster.fully_replicated_topology(table_name) or None,
        timeout_s=90.0,
        interval_s=0.5,
    ), cluster.debug_logs()
    if timings:
        timings.mark("parent.replicated_topology")
    if schema and (schema.get("unique_constraints") or schema.get("foreign_keys")):
        assert _wait_for_constraints_enforced(
            session, cluster.data_api_urls[0], table_name
        ), cluster.debug_logs()
    if timings:
        timings.mark("parent.constraints_enforced")
    documents = (
        documents
        if documents is not None
        else {
            "0:large": {
                "title": "immutable source",
                "payload": "x" * (2 * 1024 * 1024),
            },
            "0:small": {"title": "source companion"},
            "8:base": {"title": "receiver base"},
            "z:untouched": {"title": "unrelated range"},
        }
    )
    # Keep the large single-owner write outside the cross-shard transaction's
    # lower aggregate prepare limit while exercising snapshot row chunks.
    _seed_cluster_docs_when_writable(
        cluster, session, table_name, {"0:large": documents["0:large"]}
    )
    _seed_online_merge_setup_docs(
        cluster,
        session,
        table_name,
        {key: value for key, value in documents.items() if key != "0:large"},
    )
    if timings:
        timings.mark("parent.seed")
    if before_merge is not None:
        before_merge(cluster, session, table_name, documents)
    metadata_count = len(cluster.metadata_admin_urls)
    next_probe = 0
    offline_data = ()

    def current_topology():
        nonlocal next_probe
        cluster.assert_processes_alive(offline_data=offline_data)
        if cluster.backend == "raft":
            leader = cluster.metadata_leader_id_once(request_timeout_s=1.0)
            if leader is None:
                return None
            index = leader - 1
        else:
            index = next_probe % metadata_count
            next_probe += 1
        try:
            response = cluster.metadata_snapshot_response(index, request_timeout_s=2.0)
        except requests.RequestException:
            return None
        if response.status_code in (503, 504):
            return None
        return index, _check_response(response)

    initial = wait_until(current_topology, timeout_s=20.0, interval_s=0.25)
    assert initial is not None, cluster.debug_logs()
    next_route, snapshot = initial
    # Creation records the authoritative identity; logical-name annotations on
    # diagnostic snapshots are best effort and can be absent during recovery.
    table_id = cluster.table_ids[table_name]
    catalog_table = next(
        value for value in snapshot["tables"] if int(value["table_id"]) == table_id
    )
    physical_name = quote(catalog_table["name"], safe="")
    ranges = sorted(
        (value for value in snapshot["ranges"] if int(value["table_id"]) == table_id),
        key=lambda value: value["start_key"],
    )
    pair = ranges[first_merge_range : first_merge_range + 2]
    if reverse_merge:
        pair.reverse()
    donor, receiver = (int(value["group_id"]) for value in pair)
    for key, expected_range in (
        ("0:large", ranges[0]),
        ("0:small", ranges[0]),
        ("8:base", ranges[1]),
        ("z:untouched", ranges[2]),
    ):
        assert expected_range["start_key"] <= key
        assert expected_range["end_key"] is None or key < expected_range["end_key"]
    if timings:
        timings.mark("merge.discover_donor_receiver")
    # This fixture exclusively owns its unique table and donor/receiver pair.
    # A lost reply converges through that durable identity, not another POST.

    def submit_merge(remaining):
        nonlocal next_route
        cluster.assert_processes_alive()
        route = next_route % len(cluster.metadata_admin_urls)
        next_route += 1
        return session.post(
            f"{cluster.metadata_admin_urls[route]}/internal/v1/tables/{physical_name}/merge",
            headers=internal_service_headers(),
            json={
                "donor_group_id": donor,
                "receiver_group_id": receiver,
                "allow_doc_identity_reassignment": True,
            },
            timeout=min(20, remaining),
        )

    def observe_merge(remaining):
        nonlocal next_route
        cluster.assert_processes_alive()
        route = next_route % len(cluster.metadata_admin_urls)
        next_route += 1
        response = cluster.metadata_snapshot_response(
            route, request_timeout_s=min(2, remaining)
        )
        if response.status_code in (503, 504):
            return False
        snapshot = _check_response(response)
        return any(
            int(value["donor_group_id"]) == donor
            and int(value["receiver_group_id"]) == receiver
            for value in snapshot.get("merge_transitions", [])
        )

    try:
        _admit_metadata_transition(submit_merge, observe_merge)
    except AssertionError as error:
        raise AssertionError(f"{error}\n{cluster.debug_logs()}") from error
    if timings:
        timings.mark("merge.admission")
    observed_online: dict | None = None
    if after_accept is not None:
        observed_online = after_accept(
            cluster, table_id, donor, receiver, table_name, documents
        )
        offline_data = offline_data_after_accept
    if timings:
        timings.mark("merge.fault_callback_complete")
    initial_scope = observed_online["scope"] if observed_online is not None else None
    last_transition: dict | None = None
    saw_completed = False
    saw_rollback = False
    last_observed_phase = None
    deadline = time.monotonic() + 180.0
    while time.monotonic() < deadline:
        current = current_topology()
        if current is None:
            time.sleep(0.1)
            continue
        _, snapshot = current
        transitions = [
            value
            for value in snapshot.get("merge_transitions", [])
            if int(value["donor_group_id"]) == donor
            and int(value["receiver_group_id"]) == receiver
        ]
        if transitions:
            last_transition = transitions[0]
            if initial_scope is not None:
                assert last_transition.get("online") is not None, (
                    f"online merge downgraded to ordinary: {last_transition!r}"
                )
            if not expect_online:
                assert last_transition.get("online") is None, last_transition
            if last_transition["phase"] == "rolled_back":
                assert expect_quepaxa_ineligible, last_transition
                assert last_transition["rollback_reason"] == (
                    "Online merge is unavailable for these shards"
                ), last_transition
                saw_rollback = True
                break
            if not expect_online and last_transition["phase"] == "finalized":
                assert not expect_quepaxa_ineligible, last_transition
                assert last_transition.get("rollback_reason") is None, last_transition
            if last_transition.get("online") is not None:
                observed_online = last_transition["online"]
                if expected_online_version is not None:
                    assert observed_online["version"] == expected_online_version
                phase = observed_online.get("phase")
                if timings and phase != last_observed_phase:
                    timings.observe("merge.transition", merge_phase=phase)
                    last_observed_phase = phase
                if initial_scope is None:
                    initial_scope = observed_online["scope"]
                assert observed_online["scope"] == initial_scope, (
                    f"online merge replaced its admitted scope: {last_transition!r}"
                )
                if observed_online.get("phase") == "complete":
                    saw_completed = True
                    break
                assert observed_online.get("phase") != "cancelled", (
                    f"online merge canceled: {last_transition!r}\n{cluster.debug_logs()}"
                )
        if (not transitions and observed_online is not None) or (
            not expect_online
            and not expect_quepaxa_ineligible
            and last_transition
            and (not transitions or last_transition["phase"] == "finalized")
        ):
            # A guarded transition can show finalized before donor release.
            # The terminal record can also disappear between polls. In both
            # cases wait for the actual cutover in a single catalog snapshot.
            live_groups = {
                int(value["group_id"])
                for value in snapshot["ranges"]
                if int(value["table_id"]) == table_id
            }
            if (
                donor not in live_groups
                and receiver in live_groups
                and len(live_groups) == 2
            ):
                saw_completed = True
                break
        time.sleep(0.1)
    if expect_online:
        assert observed_online is not None, (
            f"never admitted online: {last_transition!r}\n{cluster.debug_logs()}"
        )
    current_ranges = [
        value for value in snapshot["ranges"] if int(value["table_id"]) == table_id
    ]
    remaining = {int(value["group_id"]) for value in current_ranges}
    if expect_quepaxa_ineligible:
        assert saw_rollback, f"missing QuePaxa merge rollback: {last_transition!r}"

        def boundaries(entries):
            return sorted(
                (int(row["group_id"]), row["start_key"], row["end_key"])
                for row in entries
            )

        assert len(remaining) == 3 and boundaries(current_ranges) == boundaries(ranges)
        if timings:
            timings.mark("merge.rolled_back")
    else:
        assert saw_completed, (
            f"{'online' if expect_online else 'guarded'} merge did not release source: "
            f"{last_transition!r}\n{cluster.debug_logs()}"
        )
        assert donor not in remaining and receiver in remaining and len(remaining) == 2
        if timings:
            timings.mark("merge.complete_and_source_released")
    if len(cluster.data_node_ids) == 5:
        for group in remaining:
            assert {
                int(intent["record"]["local_node_id"])
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            } == set(cluster.data_node_ids)
    if restore_before_merge:
        documents = {**_backup_source_docs(), **documents}
    for key, expected in documents.items():
        actual = wait_until(
            lambda key=key: _lookup_doc_from_url(
                session, cluster.data_api_urls[0], table_name, key
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        matches = actual is not None and all(
            actual.get(field) == value for field, value in expected.items()
        )
        if not matches:
            observations = []
            for api_url in cluster.data_api_urls:
                try:
                    response = session.get(
                        f"{api_url}/tables/{table_name}/documents/{key}", timeout=5
                    )
                    value = response.json() if response.status_code == 200 else None
                    observations.append(
                        {
                            "url": api_url,
                            "status": response.status_code,
                            "keys": sorted(value) if isinstance(value, dict) else None,
                            "title": value.get("title")
                            if isinstance(value, dict)
                            else None,
                            "payload_length": len(value.get("payload", ""))
                            if isinstance(value, dict)
                            else None,
                            "expected_payload_length": len(expected.get("payload", "")),
                            "id": value.get("_id") if isinstance(value, dict) else None,
                            "error": response.text[:256]
                            if response.status_code != 200
                            else None,
                        }
                    )
                except (requests.RequestException, ValueError) as exc:
                    observations.append({"url": api_url, "error": repr(exc)[:256]})
            assert matches, (
                f"restored online row mismatch {key!r}: {observations}\n{cluster.debug_logs()}"
            )
    if restore_before_merge:
        # The receiver now owns a wider range than its restore reservation.
        # Recover only a quorum, then write through both sides of that boundary.
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False, voters=(0, 1))
        for endpoint in cluster.data_api_urls[:2]:
            assert_workload_state(
                session, endpoint, table_name, table_id, rows=documents
            )
        updates = {
            key: {**documents[key], "after_merge_restart": True}
            for key in ("0:small", "8:base", "z:untouched")
        }
        counts = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table_name,
            inserts=updates,
            offline_data=(2,),
            offline_metadata=0,
        )
        assert counts is not None and counts["inserted"] == len(updates)
        documents.update(updates)
        for endpoint in cluster.data_api_urls[:2]:
            assert_workload_state(
                session, endpoint, table_name, table_id, rows=documents
            )
    if timings:
        timings.mark("verify.parent_rows")
    session.close()
    return table_name


def _quepaxa_backend(*values, test_id="quepaxa", marks=(), **options):
    return pytest.param(
        {"backend": "quepaxa", **options},
        *values,
        id=test_id,
        marks=(
            pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
            *marks,
        ),
    )


def _replication_backends(**options):
    return pytest.mark.parametrize(
        "three_by_three_backup_cluster",
        [
            pytest.param({"backend": "raft", **options}, id="raft"),
            _quepaxa_backend(**options),
        ],
        indirect=True,
    )


both_replication_backends = _replication_backends()


@_replication_backends(auth_enabled=True, metadata_auth_enabled=False)
def test_store_root_enrollment_survives_cold_catalog(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    incarnation = cluster.metadata_snapshot(0)["status"]["metadata_incarnation"]
    proof = cluster._store_root_proof(cluster.data_node_ids[0], incarnation)

    class LostReply(requests.Session):
        lost = False

        def post(self, url, **kwargs):
            mutation = url.endswith("/store-roots/enroll")
            assert not (mutation and self.lost), "replayed an uncertain enrollment"
            response = super().post(url, **kwargs)
            if mutation and response.ok:
                assert response.json() == proof["identity"]
                self.lost = True
                raise requests.ReadTimeout("lost enrollment reply")
            return response

    # Drop a real, successful reply, then use a different gateway for the
    # observation. Verify the same immutable identity after a cold quorum.
    with LostReply() as session:
        # A consistent miss is a completed observation. Retrying that miss as
        # a failed connection would block every gateway until its RPC deadline.
        # The fixture can already have enrolled its current root during
        # bootstrap. Select an unused incarnation in the same catalog.
        missing = dict(proof["identity"])
        missing["root_incarnation"] = "2" if missing["root_incarnation"] == "1" else "1"
        pending = session.post(
            cluster.data_api_urls[2] + "/store-roots/enrollment-status",
            json=missing,
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=5,
        )
        assert_catalog_outcome(pending, "MetadataMutationOutcomeUnknown")
        _enroll_store_root_once(
            session,
            None,
            proof,
            resolve_api_url=lambda _: cluster.data_api_urls[int(session.lost)],
        )
        assert session.lost
        cluster.restart_cold_majority(metadata=True)
        response = session.post(
            cluster.data_api_urls[2] + "/store-roots/enrollment-status",
            json=proof["identity"],
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=15,
        )
        assert response.status_code == 200, response.text
        assert response.json() == proof["identity"]


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend(data_voters=6)], indirect=True
)
def test_quepaxa_initial_placement_spreads_shards(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    table = "initial_placement_spreads"
    cluster._enroll_store_roots()
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 2})

    assert wait_until(
        lambda: cluster.fully_replicated_topology(
            table, shard_count=2, replica_count=3
        ),
        timeout_s=90,
    ), cluster.debug_logs()
    snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
    groups = {
        int(shard["group_id"])
        for shard in snapshot["ranges"]
        if int(shard["table_id"]) == cluster.table_ids[table]
    }
    rosters = _placement_rosters(snapshot, groups)
    assert sorted(map(len, rosters.values())) == [3, 3], rosters
    assert set().union(*rosters.values()) == set(cluster.data_node_ids), rosters


def _retained_row_markers(row, *, prefix_length=None):
    # A row can be embedded in a larger base64-encoded record. Match only
    # complete 3-byte groups, for all possible offsets of the private value.
    markers = []
    for value in row.values():
        raw = value[:prefix_length].encode()
        assert len(raw) >= 32
        markers.extend(embedded_markers(raw))
    return markers


def test_retained_marker_scan_detects_embedded_rows(tmp_path):
    value = "indexed_" + secrets.token_hex(24)
    markers = _retained_row_markers({"body": value})
    predecessor = tmp_path / "old-group"
    predecessor.mkdir()
    path = predecessor / "staged-index"
    # Force the match across the scanner's block boundary.
    padding = bytes(256 * 1024 - 9)
    raw = value.encode()
    for content in [raw] + [
        base64.b64encode(bytes(offset) + raw + b"suffix") for offset in range(3)
    ]:
        path.write_bytes(padding + content)
        with pytest.raises(AssertionError, match="staged-index"):
            _assert_markers_absent(tmp_path, markers)


def _assert_table_workspace(cluster):
    # The engine-only fixture still requires every owner role and its
    # scratch to stay inside the same private workspace through recovery.
    workspace = cluster.index_storage_workspace
    if workspace is not None:
        assert cluster.root.parent == workspace
        assert cluster.process_env["TMPDIR"] == str(workspace)
        _assert_workspace_paths(
            workspace,
            *_owner_paths(cluster),
            *cluster.voter_primary_keyrings.values(),
            *(
                path
                for overrides in cluster.voter_consensus_keyrings.values()
                for path in overrides.values()
            ),
        )
    elif cluster.backend == "raft":
        # Host qualification always requires a mounted encrypted image.
        volume = cluster.root.parent
        assert volume.is_mount()
        assert cluster.process_env["TMPDIR"] == str(volume)


def _assert_table_protection(
    cluster,
    groups,
    markers,
    *,
    full_text=False,
    selected_nodes=None,
    inventory=None,
    raft_key_ids=None,
    quepaxa_epoch=1,
):
    _assert_table_workspace(cluster)
    if cluster.backend == "quepaxa":
        return _assert_quepaxa_table_protection(
            cluster,
            groups,
            markers,
            full_text=full_text,
            selected_nodes=selected_nodes,
            inventory=inventory,
            epoch=quepaxa_epoch,
        )
    assert cluster.backend == "raft"
    ring = cluster.process_env.get("ANTFLY_RAFT_PRIMARY_KEYRING")
    projection_ring = cluster.process_env.get("ANTFLY_RAFT_DATA_KEYRING")
    wal_ring = cluster.process_env.get("ANTFLY_RAFT_WAL_KEYRING")
    if full_text or projection_ring or wal_ring:
        assert ring
    observed = {}

    def verify_store(path, owner, keyring):
        expected_id = "test" if raft_key_ids is None else raft_key_ids[Path(keyring)]
        report = _verify_directory_key(
            cluster.cli_binary, path, owner, keyring, expected_id
        )
        assert owner not in observed
        observed[owner] = report["store_id"]
        if inventory is not None:
            inventory.append((path, owner, keyring, report))

    nodes = cluster.data_node_ids if selected_nodes is None else selected_nodes
    assert nodes and set(nodes) <= set(cluster.data_node_ids)
    for node in nodes:
        node_ring = cluster.voter_primary_keyrings.get(node, ring)
        overrides = cluster.voter_consensus_keyrings.get(node, {})
        node_wal = overrides.get("ANTFLY_RAFT_WAL_KEYRING", wal_ring)
        node_projection = overrides.get("ANTFLY_RAFT_DATA_KEYRING", projection_ring)
        home = cluster.data_volumes[node - 4]
        assert home == cluster.root or home.is_mount()
        replica = home / f"data-{node}-replicas"
        if ring:
            identity = (replica / "root_identity.checkpoint").read_bytes()
            assert identity.startswith(b"AFROOTI1") and len(identity) == 32
            path, owner = _session_directory(replica, identity)
            verify_store(path, owner, node_ring)
            _assert_markers_absent(path, markers)
        if wal_ring:
            for path, owner in _raft_wal_directories(replica, node, groups, identity):
                verify_store(path, owner, node_wal)
            # Include inactive groups, snapshots and staging files.
            _assert_markers_absent(replica, markers)
        if projection_ring:
            for path, owner in _data_apply_directories(replica, groups, identity):
                verify_store(path, owner, node_projection)
                _assert_markers_absent(path, markers)
        for group in groups:
            primary = replica / f"group-{group}" / "table-db"
            assert primary.stat().st_dev == home.stat().st_dev
            if not ring:
                continue
            table_stores = _table_directory_stores(replica, group, identity, "raft")
            for path, owner in table_stores:
                verify_store(path, owner, node_ring)
            _assert_markers_absent(primary, markers)
            if full_text:
                verify_text_segments(cluster.cli_binary, *table_stores[0], node_ring)
    if not ring:
        return {}
    assert (
        len(observed)
        == len(set(observed.values()))
        == len(nodes)
        * (
            1
            + 2 * len(groups)
            + (1 + len(groups) if projection_ring else 0)
            + (len(groups) if wal_ring else 0)
        )
    )
    return observed


def _assert_quepaxa_table_protection(
    cluster,
    groups,
    markers,
    *,
    full_text=False,
    selected_nodes=None,
    inventory=None,
    rosters=None,
    epoch=1,
):
    default_ring = Path(cluster.process_env["ANTFLY_QUEPAXA_PRIMARY_KEYRING"])
    incarnation = cluster.catalog_incarnation.encode().hex()
    applications = {}
    # Keep the owner binding so a restart cannot silently swap two stores.
    stores = {}

    def verify_store(path, owner, ring, expected_id):
        verified = _verify_directory_key(
            cluster.cli_binary, path, owner, ring, expected_id=expected_id
        )
        assert owner not in stores, path
        stores[owner] = verified["store_id"]
        if inventory is not None:
            inventory.append((path, owner, ring, verified))

    nodes = cluster.data_node_ids if selected_nodes is None else selected_nodes
    assert nodes and set(nodes) <= set(cluster.data_node_ids)
    for node in nodes:
        keyring = cluster.voter_primary_keyrings.get(node, default_ring)
        key_id = json.loads(keyring.read_text())["active"]
        env = cluster.process_env | cluster.voter_consensus_keyrings.get(node, {})
        projection_keyring = Path(env["ANTFLY_QUEPAXA_DATA_KEYRING"])
        projection_key_id = json.loads(projection_keyring.read_text())["active"]
        journal_keyring = Path(env["ANTFLY_QUEPAXA_WAL_KEYRING"])
        journal_key_id = json.loads(journal_keyring.read_text())["active"]
        volume = cluster.data_volumes[node - 4]
        root = volume / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        assert identity.startswith(b"AFROOTI1") and len(identity) == 32
        verify_store(*_session_directory(root, identity), keyring, key_id)
        projection_owner = f"antfly/data-raft/apply/v1/{identity[12:28].hex()}"
        verify_store(
            root / "data-apply-store",
            f"{projection_owner}/root",
            projection_keyring,
            expected_id=projection_key_id,
        )
        for group in groups:
            if rosters is not None and node not in rosters[group]:
                continue
            table_stores = _table_directory_stores(root, group, identity)
            for path, owner in table_stores:
                verify_store(path, owner, keyring, key_id)
            if full_text:
                verify_text_segments(cluster.cli_binary, *table_stores[0], keyring)
            # Resolve the expected generation from membership, never by
            # selecting whichever predecessor or successor file is present.
            journal = root / QuePaxaShard.wal_path(group, node, epoch)
            assert (journal / "wal.protection").is_file()
            application = _quepaxa_application(journal, group)
            assert (
                application
                and applications.setdefault(group, application) == application
            )
            verify_store(
                journal,
                QuePaxaShard(group, application, epoch).wal_owner(node, incarnation),
                journal_keyring,
                journal_key_id,
            )
            projection = root / "data-apply-groups" / f"group-{group}"
            verify_store(
                projection,
                f"{projection_owner}/group-{group}",
                projection_keyring,
                expected_id=projection_key_id,
            )
        _assert_markers_absent(root, markers)
    assert len(stores) == len(set(stores.values())), "duplicate directory store ID"
    return stores


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            protect_quepaxa_replica=True, owner_volume=True, transfer_key_id="transfer"
        )
    ],
    indirect=True,
)
@pytest.mark.parametrize("backfill", [False, True])
def test_encrypted_quepaxa_graph_cold_restart(
    three_by_three_backup_cluster, backfill, secondary_index_recovery
):
    with secondary_index_recovery(three_by_three_backup_cluster):
        _exercise_graph_cold_restart(three_by_three_backup_cluster, backfill=backfill)


@pytest.mark.parametrize("backfill", [False, True])
def test_encrypted_raft_graph_cold_restart(
    monkeypatch, backfill, secondary_index_recovery
):
    from encrypted_volumes import encrypted_image

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("raft-graph") as work:
        if not backfill:
            monkeypatch.setenv("ANTFLY_RAFT_CHECKPOINT_ENTRIES", "12")
        _isolate_owner_workspace(monkeypatch, work)
        cluster = ThreeByThreeBackupCluster(
            binary,
            backend="raft",
            root_parent=work,
            protect_primary=True,
            protect_raft_transfer=True,
            transfer_key_id="transfer",
            protect_raft_wal=True,
        )
        try:
            with secondary_index_recovery(cluster, work):
                _exercise_graph_cold_restart(cluster, backfill=backfill)
        finally:
            cluster.stop()


def _rotate_stopped_replica_stores(cluster, inventory, observed, *, shards=1):
    """Rotate the stopped fixture's complete directory inventory before recovery."""
    from test_encrypted_volume_recovery import keyring

    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.evidence import data_root_id
        from recovery.replica_directories import raft_catalog_targets
        from recovery.quepaxa import catalog_targets

    binary = cluster.cli_binary
    backend = cluster.backend
    # Per voter, the session directory and apply root are shared. Each
    # range adds a primary, change journal, apply projection and WAL.
    counts = {"primary": 1 + 2 * shards, "data": 1 + shards, "wal": shards}
    counts["metadata"] = 2 if backend == "raft" else 1
    if cluster.metadata_auth_enabled:
        # Auth is under --data-dir, separate from the catalog voter root.
        # This fixture uses the metadata provider fallback for its envelope.
        counts["metadata"] += 1
    if backend == "quepaxa":
        # The catalog and data quorum share a WAL keyring. Include both in
        # the same cut so restarting the catalog never needs the old key.
        counts["wal"] += 1
    settings = {
        role: f"ANTFLY_{backend.upper()}_{role.upper()}_KEYRING" for role in counts
    }
    original = {role: cluster.root / f"{role}-keyring.json" for role in counts}
    for role, setting in settings.items():
        if Path(cluster.process_env[setting]) != original[role]:
            pytest.fail(f"index rotation requires a fixture-owned {role} keyring")
    assert all(process.poll() is not None for process in cluster.data_procs)
    targets = list(inventory)
    identities = dict(observed)
    for process in cluster.metadata_procs:
        process.kill()
    for process in cluster.metadata_procs:
        process.wait(timeout=10)

    def verify_auth(path, owner, ring, receipt):
        result = subprocess.run(
            [binary, "storage", "verify-auth-store", path, ring],
            stdin=subprocess.DEVNULL,
            check=True,
            timeout=60,
            capture_output=True,
        )
        report = json.loads(result.stdout)
        assert report["owner"] == owner and report["directory"] == receipt
        return report["user_records"], report["policy_records"]

    auth_records = {}
    for node in range(1, 4):
        root = cluster.root / f"metadata-{node}-replicas"
        stores = (
            raft_catalog_targets(node)
            if backend == "raft"
            else catalog_targets(node, cluster.catalog_incarnation.encode().hex())
        )
        for target in stores:
            path = root / target.path
            ring = original[target.role]
            receipt = _verify_directory_key(binary, path, target.owner, ring, "test")
            identities[target.owner] = receipt["store_id"]
            targets.append((path, target.owner, ring, receipt))
        if cluster.metadata_auth_enabled:
            path = cluster.root / f"metadata-{node}" / "metadata" / "auth"
            identity = data_root_id((path / "root_identity.checkpoint").read_bytes())
            owner = f"antfly/auth-store/v1/{identity.hex()}"
            ring = original["metadata"]
            receipt = _verify_directory_key(binary, path, owner, ring, "test")
            auth_records[path] = verify_auth(path, owner, ring, receipt)
            identities[owner] = receipt["store_id"]
            targets.append((path, owner, ring, receipt))

    assert len(targets) == len(identities) == len(set(identities.values()))
    assert {path / "directory.key" for path, _, _, _ in targets} == set(
        cluster.root.rglob("directory.key")
    )
    assert len(targets) == sum(counts.values()) * 3
    for role, count in counts.items():
        assert sum(Path(key) == original[role] for _, _, key, _ in targets) == count * 3
    ids = {role: f"index-successor-{role}" for role in counts}
    successors = {
        role: keyring(cluster.root / f"{ids[role]}.json", ids[role]) for role in counts
    }
    roles = {ring: role for role, ring in original.items()}
    snapshots = set()
    for entry in targets:
        path, owner, key, _ = entry
        role = roles[Path(key)]
        successor = successors[role]
        receipt = _rewrap_index_store(cluster, entry, successor, ids[role], snapshots)
        if path in auth_records:
            assert verify_auth(path, owner, successor, receipt) == auth_records[path]
        assert receipt["store_id"] == identities[owner]
    if backend == "raft":
        assert snapshots == set(cluster.root.glob("data-*-replicas/**/*.snap"))
    for role, setting in settings.items():
        original[role].unlink()
        cluster.process_env[setting] = str(successors[role])
    cluster.restart_crashed_nodes(metadata=True, indices=range(3))
    return (
        successors["primary"],
        {successors[role]: ids[role] for role in counts},
        len(targets),
    )


def _rewrap_index_store(cluster, entry, successor, key_id, snapshots):
    """Rotate a stopped index fixture store and any Raft WAL-owned snapshots."""
    binary = cluster.cli_binary
    path, owner, key, before = entry
    if cluster.backend == "raft" and path.parts[-2:] == ("raft-log", "state-wal"):
        for snapshot in (path.parent.parent / "snapshots").rglob("*.snap"):
            _raft_snapshot_command(binary, snapshot, owner, key, successor)
            _raft_snapshot_command(binary, snapshot, owner, key, reject=True)
            _raft_snapshot_command(binary, snapshot, owner, successor)
            snapshots.add(snapshot)
    envelope_rotation.rewrap(binary, path, owner, key, successor)
    return envelope_rotation.verified_successor(
        binary, path, owner, key, successor, {"id": "test"}, {"id": key_id}, before
    )


def _is_replica_store(directory):
    return (
        directory.name == "data-apply-store"
        or directory.parent.name == "data-apply-groups"
        or directory.parts[-2:] == ("raft-log", "state-wal")
        or (directory.name == "wal" and directory.parent.name.startswith("node-"))
    )


def _assert_replica_wal_controls(copies, report=None):
    receipts = None if report is None else {row["ref"]: row for row in report["copies"]}
    refs = _assert_wal_controls(copies, receipts, replica=True)
    if report is not None:
        paths = {row["ref"]: Path(row["path"]) for row in copies if row["ref"] in refs}
        covered = set()
        for cut in report["directory_envelope_coverage"]:
            expected = {
                ref for ref, path in paths.items() if path.is_relative_to(cut["path"])
            }
            assert cut.get("replica_wal_refs", []) == sorted(expected)
            covered.update(expected)
        assert covered == refs


def _assert_wal_controls(copies, receipts=None, *, unlogged=None, replica=False):
    """Match each stopped store control to its physical envelope and audit receipt."""
    keys = {}
    for row in copies:
        if row["format"] != "directory_key" or row["owner"].startswith(
            "quepaxa-history-archive/"
        ):
            continue
        directory = Path(row["path"]).parent
        if replica:
            if not _is_replica_store(directory):
                continue
        elif directory.name != "api-transaction-sessions" and not re.fullmatch(
            r"table-db(?:\.frozen-import-[0-9a-f]{64})?(?:\.restore-stage-[a-fA-F0-9]+-[a-fA-F0-9]+)?",
            directory.name,
        ):
            continue
        keys[directory] = row
    assert keys
    expected = {}
    for directory, key in keys.items():
        marker = directory / "wal.protection"
        if directory == unlogged:
            expected[marker] = key, "unlogged_protection"
            assert not any((directory / "wal").glob("*"))
            continue
        expected[marker] = key, "wal_protection"
        expected[directory / "wal/index"] = key, "wal_current"
        for name, kind in (
            ("checkpoint.index", "wal_checkpoint"),
            ("replay.index", "wal_replay"),
        ):
            path = directory / "wal" / name
            if path.is_file():
                expected[path] = key, kind
    controls = set()
    for row in copies:
        path = Path(row["path"])
        if path.name == "wal.protection" and path.parent in keys:
            directory = path.parent
        elif (
            path.parent.name == "wal"
            and path.parent.parent in keys
            and path.suffix != ".log"
        ):
            directory = path.parent.parent
        else:
            continue
        key, kind = expected.pop(path)
        controls.add(row["ref"])
        assert row["format"] == "directory_manifest_artifact"
        assert row["kind"] == kind
        assert row["ref"] == f"{key['ref']}/{path.relative_to(directory)}"
        assert row["sha256"] == file_sha256(path).hex()
        assert row["envelope"] == key["path"]
        assert row["envelope_sha256"] == key["sha256"]
        assert row["owner"] == key["owner"]
        assert row["recovery_profile"] == key["recovery_profile"]
        assert "lsm_scope" not in row and "index_name" not in row
        if receipts is not None:
            receipt, parent = receipts[row["ref"]], receipts[key["ref"]]
            assert receipt["envelope_sha256"] == key["sha256"]
            for field in ("object_id", "status", "wrapping_key_id"):
                assert receipt[field] == parent[field]
    assert not expected
    return controls


def _assert_independent_journals(copies, receipts=None, *, unlogged=None):
    """Compare stopped replica journals with their own physical keys and files."""
    _assert_wal_controls(copies, receipts, unlogged=unlogged)
    keys = {
        Path(row["path"]).parent: row
        for row in copies
        if row["format"] == "directory_key"
    }
    primaries = {root for root in keys if root.name == "table-db"}
    assert primaries
    for primary in primaries:
        root = primary / "change_journal"
        journal = keys[root]
        assert journal["owner"] != keys[primary]["owner"]
        assert "inherited_journal_marker_sha256" not in keys[primary]
        expected = {
            path
            for path in root.rglob("*")
            if path.is_file()
            and path.name not in ("directory.key", "writer.lock", "wal.lock")
        }
        assert {root / "wal.protection", root / "manifest.bin"} <= expected
        if primary == unlogged:
            assert not any(path.is_relative_to(root / "wal") for path in expected)
        else:
            assert root / "wal/index" in expected
        members = [
            row
            for row in copies
            if row["format"] != "directory_key"
            and Path(row["path"]).is_relative_to(root)
        ]
        assert len(members) == len(expected)
        assert {Path(row["path"]) for row in members} == expected
        for row in members:
            path = Path(row["path"])
            assert row["envelope"] == journal["path"]
            assert row["envelope_sha256"] == journal["sha256"]
            assert row["owner"] == journal["owner"]
            assert row["recovery_profile"] == journal["recovery_profile"]
            assert "lsm_scope" not in row and "index_name" not in row
            if path.suffix == ".log":
                assert row["format"] == "directory_wal_segment"
                assert row["lane"] == (
                    "changefeed" if path.parent.name == "replay" else "main"
                )
                assert row["segment"] == int(path.stem)
            elif path.suffix == ".tbl":
                assert row["kind"] == "directory_run" and row["artifact_id"] == int(
                    path.stem
                )
            else:
                assert row["format"] == "directory_manifest_artifact"
            if receipts is not None:
                receipt = receipts[row["ref"]]
                assert receipt["object_id"] == receipts[journal["ref"]]["object_id"]
                assert (
                    receipt["object_id"] != receipts[keys[primary]["ref"]]["object_id"]
                )
                assert receipt["envelope_sha256"] == journal["sha256"]
                assert receipt["status"] == receipts[journal["ref"]]["status"]


def _audit_index_inventory(
    cluster,
    group,
    unbound,
    *,
    graph=False,
    sparse=False,
    interrupted=False,
    rolling=False,
):
    """Collect from a stopped cohort, then authenticate every listed member."""
    scripts = REPO_ROOT.parent / "scripts"
    profiles = cluster.root / "vector-profiles.json"
    inventory = cluster.root / "vector-inventory.json"
    prefix = f"ANTFLY_{cluster.backend.upper()}_"
    profiles.write_text(
        json.dumps(
            {
                role: {"keyring": str(cluster.process_env[prefix + role + "_KEYRING"])}
                for role in ("PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT")
            }
        )
    )
    common = ["--antfly", cluster.cli_binary, "--keyring-profiles", profiles]
    raft = cluster.backend == "raft"
    if raft:
        command = [
            scripts / "collect_raft_snapshot_inventory.py",
            "--members",
            *map(str, cluster.data_node_ids),
        ]
    else:
        command = [
            scripts / "collect_quepaxa_data_inventory.py",
            "--incarnation",
            cluster.catalog_incarnation,
            "--members",
            *map(str, cluster.data_node_ids),
        ]
    disk_ids = {}
    roots = []
    primaries = set()
    snapshots = set()
    for node in cluster.data_node_ids:
        root = cluster.root / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        disk_ids[node] = identity[12:28].hex()
        voter = root / f"group-{group}/node-{node}"
        primary = voter.parent / "table-db"
        primaries.add(primary / "directory.key")
        if raft:
            snapshots.update((voter / "snapshots").rglob("*.snap"))
            _, owner = next(_raft_wal_directories(root, node, [group], identity))
            command.extend(
                [
                    "--voter",
                    voter,
                    owner,
                    cluster.process_env[prefix + "DATA_SNAPSHOT_SCOPE"],
                    "--table",
                    voter,
                    "PRIMARY",
                    "--voter-profiles",
                    voter,
                    "WAL",
                    "DATA_SNAPSHOT",
                    "--apply-profile",
                    voter,
                    "DATA",
                ]
            )
            roots.extend(
                [
                    voter,
                    primary,
                    root / "data-apply-store",
                    root / f"data-apply-groups/group-{group}",
                    root / "api-transaction-sessions",
                ]
            )
        else:
            app, _ = applied_checkpoint(
                (voter / "quepaxa-applied.v1").read_bytes(), group
            )
            command.extend(
                [
                    "--voter",
                    str(node),
                    root,
                    identity[12:28].hex(),
                    "WAL",
                    "DATA",
                    "PRIMARY",
                    "--disk-shard",
                    root,
                    str(group),
                    str(app),
                    "1",
                ]
            )
            roots.append(root)
    candidate = subprocess.run(
        [sys.executable, "-B", *command, *common], capture_output=True, timeout=90
    )
    if interrupted:
        assert candidate.returncode == 2 and not candidate.stdout, candidate.stderr
        assert b"unfinished secondary index publication" in candidate.stderr, (
            candidate.stderr
        )
        return
    if unbound:
        # A crash can leave complete appends beyond the checkpoint.
        # Their frame scans passed, but only writer replay can commit them.
        assert candidate.returncode == 2 and not candidate.stdout
        assert any(
            candidate.stderr.rstrip().endswith(
                f"active vector WAL needs writer recovery: {path}".encode()
            )
            for path in unbound
        ), candidate.stderr
        return
    assert candidate.returncode == 0, candidate.stderr
    inventory.write_bytes(candidate.stdout)
    copies = json.loads(inventory.read_bytes())["copies"]
    live = LiveReplicaOwners()
    envelopes = [row for row in copies if row["format"] == "directory_key"]
    for node, root_id in disk_ids.items():
        disk = cluster.root / f"data-{node}-replicas"
        rows = [row for row in envelopes if Path(row["path"]).is_relative_to(disk)]
        paths = {row["ref"]: row["path"] for row in rows}
        owners = {row["ref"]: row["owner"] for row in rows}
        member = dict(
            cluster="index-audit", voter=str(node), data_root_id=root_id, stores=paths
        )
        assert len(paths) == 6
        assert live.bind_member(member, paths, owners) == dict.fromkeys(paths, node)
    assert {
        Path(row["path"]) for row in copies if row.get("secondary_index_version") == 6
    } == primaries
    assert {
        Path(row["path"]) for row in copies if row.get("kind") == "index_repair"
    } == {
        path
        for envelope in primaries
        if (path := envelope.with_name("index_repair.checkpoint")).exists()
    }
    assert {
        Path(row["path"]) for row in copies if row["format"] == "raft_snapshot"
    } == snapshots
    tables = {key.parent for key in primaries}
    if graph:
        verify_text_inventory(tables, copies)
        verify_graph_inventory(tables, copies)
    else:
        verify_vector_inventory(tables, copies)
        if sparse:
            verify_sparse_inventory(tables, copies)
    for scope in (
        ["graph_forward", "graph_reverse"] if graph else ["sparse"] if sparse else []
    ):
        assert {
            Path(row["envelope"]) for row in copies if row.get("lsm_scope") == scope
        } == primaries
        for envelope in primaries:
            kinds = {
                row.get("kind")
                for row in copies
                if row.get("lsm_scope") == scope and Path(row["envelope"]) == envelope
            }
            assert (
                "sealed" in kinds or {"descriptor", "checkpoint", "journal"} <= kinds
            ), (scope, kinds)
    pointers = {
        path
        for envelope in primaries
        for path in envelope.parent.glob("indexes/*/.antfly-active-index-root")
    }
    assert pointers == {
        Path(item["path"]) for item in copies if item.get("kind") == "active_index_root"
    }
    manifests = {
        path
        for envelope in primaries
        for path in envelope.parent.rglob("manifest*")
        if (
            "indexes" in path.relative_to(envelope.parent).parts
            or path.parent == envelope.parent / "change_journal"
        )
        and path.is_file()
        and (path.name == "manifest.bin" or path.name.startswith("manifest-"))
    }
    markers = {
        path
        for envelope in primaries
        for path in envelope.parent.rglob("wal.protection")
        if "indexes" in path.relative_to(envelope.parent).parts
        or path.parent == envelope.parent / "change_journal"
    }
    markers.update(
        Path(row["path"]).with_name("wal.protection")
        for row in envelopes
        if Path(row["path"]).parent.name in ("table-db", "api-transaction-sessions")
        or _is_replica_store(Path(row["path"]).parent)
    )
    assert markers == {
        Path(item["path"]) for item in copies if item.get("kind") == "wal_protection"
    }
    controls = {
        path
        for marker in markers
        for name in ("index", "checkpoint.index", "replay.index")
        if (path := marker.parent / "wal" / name).is_file()
    }
    assert controls == {
        Path(item["path"])
        for item in copies
        if item.get("kind") in {"wal_current", "wal_checkpoint", "wal_replay"}
    }
    assert manifests | markers | controls == {
        Path(item["path"])
        for item in copies
        if item["format"] == "directory_manifest_artifact"
    } | {
        Path(item["path"]) / "manifest.bin"
        for item in copies
        if item["format"] == "directory_index_checkpoint"
    }
    # Every physical index member must retain its primary key dependency.
    primary_ring = Path(cluster.process_env[prefix + "PRIMARY_KEYRING"])
    active_key = json.loads(primary_ring.read_text())["active"]
    verify = subprocess.run(
        [
            sys.executable,
            "-B",
            scripts / "verify_retained_backup_keys.py",
            inventory,
            *common,
            "--require-key-descriptors",
            "--retiring-key",
            active_key,
            *(arg for path in roots for arg in ("--directory-envelope-root", path)),
        ],
        capture_output=True,
        timeout=180,
    )
    assert verify.returncode == 1, (verify.stderr, verify.stdout[:1500])
    report = json.loads(verify.stdout)
    receipts = {row["ref"]: row for row in report["copies"]}
    assert len(receipts) == len(copies)
    _assert_independent_journals(copies, receipts)
    _assert_replica_wal_controls(copies, report)
    manifest = _check_voter_fleet(
        inventory,
        roots,
        report,
        [active_key],
        1,
        transfer_scope=cluster.process_env[prefix + "DATA_SNAPSHOT_SCOPE"]
        if snapshots
        else None,
    )
    resources = manifest["scopes"][0]["resources"]
    assert len(resources) == len(copies)
    indexed = {
        resources[usage["resource_index"]]["resource"]["ref"]
        for key in manifest["key_index"]
        if key["key_reference"] == active_key
        for usage in key["resources"]
    }
    for item in copies:
        if item["recovery_profile"] == "PRIMARY":
            assert item["ref"] in indexed
            receipt = receipts[item["ref"]]
            assert receipt["status"] == "requires_key", receipt
            assert receipt["wrapping_key_id"] == active_key, receipt
    if rolling:
        # Pin the stopped cut before allowing any successor to reopen it.
        assert graph
        args = list(verify.args)
        args[args.index("--retiring-key") + 1] = "test"
        prior = subprocess.run(args, capture_output=True, timeout=180)
        assert prior.returncode == 0, (prior.stderr, prior.stdout[:1200])
        (cluster.root / "index-predecessor-audit.json").write_bytes(prior.stdout)
    return {
        Path(item["path"]): receipts[item["ref"]]["target_sha256"]
        for item in copies
        if item.get("kind") == "active_index_root"
    }


def _interrupt_graph_controls(cluster, group, pointers):
    """Model loss before rename using actual protected control bytes."""
    staged = {}
    for node in cluster.data_node_ids:
        primary = cluster.root / f"data-{node}-replicas/group-{group}/table-db"
        # A backfill publishes a shadow. Only the selected generation is
        # reopened for writing. Retained generations must remain untouched.
        graph = primary / "indexes/links"
        pointer = graph / ".antfly-active-index-root"
        if pointer.exists():
            digest = pointers[pointer]
            (graph,) = (
                candidate
                for candidate in primary.glob(".repair-shadow-*/indexes/links")
                if hashlib.sha256(
                    str(candidate.relative_to(primary)).encode()
                ).hexdigest()
                == digest
            )
        controls = (
            graph / "forward/wal/index",
            graph / "reverse/manifest.bin",
            graph / "reverse/wal.protection",
        )
        for control in controls:
            raw = control.read_bytes()
            assert len(raw) > 1
            for nonce, data in enumerate((raw[: len(raw) // 2], raw), start=87123):
                path = control.with_name(f"{control.name}.tmp-{nonce}")
                with path.open("xb") as output:
                    output.write(data)
                staged[path] = data
    _audit_index_inventory(cluster, group, set(), graph=True, interrupted=True)
    assert all(path.read_bytes() == data for path, data in staged.items())
    return staged


def _restart_index_voters(
    cluster,
    group,
    markers,
    verify,
    *,
    rotate,
    previous,
    audit_vectors=False,
    additional_postings=(),
):
    """Authenticate each stopped replica at the same cut as the key inventory."""
    for process in cluster.data_procs:
        process.kill()
    for process in cluster.data_procs:
        process.wait(timeout=10)
    inventory = []
    key_ids = previous[1] if previous is not None else None
    observed = _assert_table_protection(
        cluster, [group], markers, inventory=inventory, raft_key_ids=key_ids
    )
    if previous is not None:
        assert observed == previous[0]
    if rotate and previous is None:
        ring, key_ids, _ = _rotate_stopped_replica_stores(cluster, inventory, observed)
    else:
        ring = Path(
            cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
        )
    unbound = set()
    for node in cluster.data_node_ids:
        root = cluster.root / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        primary, owner = _table_directory_stores(
            root, group, identity, cluster.backend
        )[0]
        # Readers can omit a repair checkpoint until the first repair.
        # Every durable shadow must have its own root's replay state.
        repair = primary / "index_repair.checkpoint"
        if any(primary.glob(".repair-shadow-*")):
            assert repair.is_file(), repair
        if repair.exists():
            verify_index_repair(cluster.cli_binary, primary, owner, ring)
        for staged_repair in primary.glob(repair.name + ".tmp-*"):
            # A killed writer may have written only part of the staging header.
            with staged_repair.open("rb") as stream:
                assert b"AFDMCK04".startswith(stream.read(8)), staged_repair
        result = verify(cluster.cli_binary, primary, owner, ring, *additional_postings)
        if audit_vectors:
            unbound.update(result)
    if audit_vectors:
        if previous is not None:
            # A cold writer has replayed and fenced the active tail. There
            # have been no user writes since that restart.
            assert not unbound, unbound
        _audit_index_inventory(
            cluster, group, unbound, sparse=verify is _verify_vector_files
        )
    staged = {}
    if verify is verify_graph_files:
        pointers = _audit_index_inventory(
            cluster,
            group,
            unbound,
            graph=True,
            rolling=previous is not None,
        )
        if previous is None:
            staged = _interrupt_graph_controls(cluster, group, pointers)
    cluster.restart_crashed_nodes(
        metadata=False, indices=range(len(cluster.data_procs))
    )
    if staged:
        assert wait_until(
            lambda: all(not path.exists() for path in staged),
            timeout_s=15,
        ), [str(path) for path in staged if path.exists()]
    return observed, key_ids


def _create_graph_index(session, api_url, table, *, with_field=False):
    index = {"type": "graph", "name": "links", "edge_types": [{"name": "cites"}]}
    if with_field:
        index["edge_types"].append({"name": "parent", "field": "parent_id"})
    assert_created_index(
        _check_response(
            session.post(
                f"{api_url}/tables/{table}/indexes/links",
                json=index,
                timeout=30,
            )
        ),
        "links",
        "graph",
    )


def _check_graph_edge(session, cluster, apis, table, edge, *, edge_type="cites"):
    assert apis
    query = edge.query(edge_type=edge_type)
    last = {}

    def visible(api_url):
        try:
            response = session.post(
                f"{api_url}/tables/{table}/query", json=query, timeout=5
            )
        except requests.ReadTimeout:
            # A read barrier may outlive one poll during projection repair.
            # Keep the same overall deadline and require an exact response.
            last[api_url] = "read timeout"
            return False
        if response.status_code in (404, 409, 503):
            last[api_url] = response.status_code
            return False
        body = _check_response(response)
        if edge.matches(body):
            return True
        last[api_url] = {
            name: len(result["nodes"])
            for name, result in body["responses"][0]["graph_results"].items()
        }
        return False

    for api in apis:
        if not wait_until(lambda: visible(api), timeout_s=45):
            pytest.fail(
                f"Graph {edge_type} did not converge on {cluster.backend} at {api}: {last!r}\n"
                f"{cluster.debug_logs()}"
            )


def _exercise_graph_split_routes(cluster):
    """Probe reverse routes on both shards as each serving projection opens."""
    table = f"graph_routes_{time.time_ns()}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 2})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        )
        assert topology is not None, cluster.debug_logs()
        source = "0:" + secrets.token_hex(24)
        target = "z:" + secrets.token_hex(24)
        redirected = "0:" + secrets.token_hex(24)
        seed_row = {"body": secrets.token_hex(32)}
        seed = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={
                "0:seed": {**seed_row, "parent_id": [target, target]},
                "z:seed": {"body": secrets.token_hex(32)},
            },
            sync_level="full_index",
        )
        assert seed is not None and seed["inserted"] == 2
        _create_graph_index(session, cluster.data_api_urls[0], table, with_field=True)
        for edge in (
            GraphEdge(source, target),
            GraphEdge(source, redirected, (target,)),
        ):
            docs = edge.documents()
            if edge.previous:
                # Clear the backfilled field with no replacement artifact.
                # The old destination still exists on the other shard.
                docs["0:seed"] = seed_row
            response = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=docs,
                sync_level="full_index",
            )
            assert response is not None and response["inserted"] == len(docs)
            _check_graph_edge(session, cluster, cluster.data_api_urls, table, edge)
            _check_graph_edge(
                session,
                cluster,
                cluster.data_api_urls,
                table,
                GraphEdge("0:seed", None if edge.previous else target, edge.previous),
                edge_type="parent",
            )
        # The two destinations must actually occupy different groups.
        _assert_group_local_rows(
            cluster,
            topology,
            {key: {"title": "destination"} for key in (target, redirected)}
            | {"0:seed": seed_row},
        )


def _wait_for_graph_publication(cluster, group):
    # Full-index acknowledgement can precede a follower's final rename.
    # Observe two matching generations before deliberately killing the cohort.
    # The stopped inventory still rejects any unfinished file left by the crash.
    previous = None

    def stable():
        nonlocal previous
        generation = {}
        try:
            for node in cluster.data_node_ids:
                primary = cluster.root / f"data-{node}-replicas/group-{group}/table-db"
                if not any(primary.rglob("indexes/links")):
                    previous = None
                    return False
                for path in primary.rglob("*"):
                    if "indexes" not in path.relative_to(primary).parts:
                        continue
                    if ".tmp-" in path.name or path.name.endswith(".tmp"):
                        previous = None
                        return False
                    info = path.lstat()
                    generation[path] = (info.st_ino, info.st_size, info.st_mtime_ns)
        except FileNotFoundError:
            previous = None
            return False
        settled = previous == generation
        previous = generation
        return settled

    assert wait_until(stable, timeout_s=30, interval_s=0.2), cluster.debug_logs()


def _exercise_graph_cold_restart(cluster, *, backfill):
    table = f"graph_store_{time.time_ns()}"
    start, end, replacement = (secrets.token_hex(24) for _ in range(3))
    markers = _retained_row_markers(
        {"source": start, "target": end, "replacement": replacement}
    )
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology is not None, cluster.debug_logs()
        (group,) = topology[1]
        seed_docs = {}
        if backfill:
            row = {"body": secrets.token_hex(32), "parent_id": end}
            markers.extend(_retained_row_markers(row))
            seed_docs["0:seed"] = row
            seed = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=seed_docs,
                sync_level="full_index",
            )
            assert seed is not None and seed["inserted"] == 1
        _create_graph_index(
            session, cluster.data_api_urls[0], table, with_field=backfill
        )

        def check_edges(edge):
            _check_graph_edge(session, cluster, cluster.data_api_urls, table, edge)
            if backfill:
                _check_graph_edge(
                    session,
                    cluster,
                    cluster.data_api_urls,
                    table,
                    GraphEdge("0:seed", edge.target, edge.previous),
                    edge_type="parent",
                )

        previous = None
        for edge in (GraphEdge(start, end), GraphEdge(start, replacement, (end,))):
            docs = edge.documents()
            if backfill and edge.previous:
                seed_docs["0:seed"]["parent_id"] = edge.target
                docs.update(seed_docs)
            batch = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=docs,
                sync_level="full_index",
            )
            # Document reads cannot establish an acknowledged index barrier.
            assert batch is not None and batch["inserted"] == len(docs), (
                cluster.debug_logs()
            )
            check_edges(edge)
            destinations = seed_docs | {
                key: {"title": "destination"} for key in (*edge.previous, edge.target)
            }
            _assert_group_local_rows(cluster, topology, destinations)
            if cluster.backend == "raft" and not backfill and previous is not None:
                # Drive compaction under the successor keys before taking the
                # stopped audit. Idle graph reads do not advance the Raft log.
                directories = [
                    cluster.root
                    / f"data-{node}-replicas/group-{group}/node-{node}/snapshots"
                    for node in cluster.data_node_ids
                ]

                def checkpointed():
                    return any(
                        any(directory.glob("state-*.snap")) for directory in directories
                    )

                for sequence in range(30):
                    if checkpointed():
                        break
                    probe = {"checkpoint-probe": {"title": str(sequence)}}
                    _batch_cluster_docs_when_writable(
                        cluster, session, table, inserts=probe
                    )
                    destinations.update(probe)
                assert wait_until(checkpointed, timeout_s=30), cluster.debug_logs()
            _wait_for_graph_publication(cluster, group)
            previous = _restart_index_voters(
                cluster,
                group,
                markers,
                verify_graph_files,
                rotate=True,
                previous=previous,
            )
            check_edges(edge)
            _assert_group_local_rows(cluster, topology, destinations)
        _roll_index_voters(
            cluster,
            table,
            topology,
            destinations,
            lambda: check_edges(edge),
            expect_snapshots=cluster.backend == "raft" and not backfill,
        )
    if backfill:
        # Rotate the original table before creating additional stores so the
        # stopped-voter audit still accounts for the entire key inventory.
        _exercise_graph_split_routes(cluster)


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
@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "admission", ["resident", "backfill", "immediate", "generated", "chunked", "leann"]
)
def test_encrypted_vector_indexes_cold_restart(
    request, monkeypatch, backend, admission, secondary_index_recovery
):
    from encrypted_volumes import encrypted_image

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image(f"{backend}-vectors") as work:
        _isolate_owner_workspace(monkeypatch, work)
        if admission in ("generated", "chunked"):
            provider = request.getfixturevalue("rate_limited_openai_embedder")
            provider.allow_all_requests()
            monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
        cluster = ThreeByThreeBackupCluster(
            binary,
            backend=backend,
            root_parent=work,
            protect_primary=True,
            protect_raft_transfer=backend == "raft",
            protect_raft_wal=backend == "raft",
            protect_quepaxa_replica=backend == "quepaxa",
        )
        try:
            with secondary_index_recovery(cluster, work), requests.Session() as session:
                if admission in ("generated", "chunked"):
                    _exercise_generated_vectors(
                        cluster, session, provider, chunked=admission == "chunked"
                    )
                elif admission == "leann":
                    _exercise_encrypted_leann(cluster, session)
                else:
                    _exercise_encrypted_vectors(cluster, session, admission)
        finally:
            cluster.stop()


def _wait_for_active_leann(cluster, group, node, name):
    replica = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
    identity = (replica / "root_identity.checkpoint").read_bytes()
    primary, owner = _table_directory_stores(replica, group, identity, cluster.backend)[
        0
    ]
    ring = cluster.voter_primary_keyrings.get(
        node,
        Path(cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]),
    )
    probe = partial(
        verify_active_leann,
        cluster.cli_binary,
        primary,
        owner,
        ring,
        name,
        replicated=cluster.backend == "quepaxa",
    )
    assert wait_until(probe, timeout_s=30), (primary, name, cluster.debug_logs())


def _exercise_encrypted_leann(cluster, session):
    from test_index_lifecycle import _leann_doc, _leann_index_definition, _leann_vector

    table, index = "encrypted_leann", "profiles"
    _create_cluster_table_when_admitted(
        cluster,
        session,
        table,
        {"num_shards": 1, "indexes": {index: _leann_index_definition()}},
    )
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert topology, cluster.debug_logs()
    (group,) = topology[1]
    keys = [secrets.token_hex(24) for _ in range(300)]
    successor = secrets.token_hex(24)
    markers = _retained_row_markers({0: keys[7], 1: keys[-1], 2: successor})
    markers.append(struct.pack("<8f", *_leann_vector(7)))

    # DataServer.enablesReplicatedLeann selects the committed graph for
    # QuePaxa. Raft rebuilds the graph locally on each shard owner.
    replicated = cluster.backend == "quepaxa"

    def verify(binary, primary, owner, ring):
        verify_leann_files(binary, primary, owner, ring, index, replicated=replicated)

    previous = None
    for replaced in (False, True):
        expected = successor if replaced else keys[7]
        docs = (
            {successor: _leann_doc(index, 7)}
            if replaced
            else {key: _leann_doc(index, i) for i, key in enumerate(keys)}
        )
        result = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=docs,
            deletes=(keys[7],) if replaced else (),
            sync_level="full_index",
            timeout_s=60,
        )
        assert result is not None and result["inserted"] == len(docs), (
            cluster.debug_logs()
        )
        probes = [
            (index, _leann_vector(7), expected),
            (index, _leann_vector(299), keys[-1]),
        ]
        _check_vector_probes(cluster, session, table, probes)
        for node in cluster.data_node_ids:
            _wait_for_active_leann(cluster, group, node, index)
        previous = _restart_index_voters(
            cluster, group, markers, verify, rotate=True, previous=previous
        )
        _check_vector_probes(cluster, session, table, probes)


def _generated_index_definition(provider, *, chunked):
    index = {
        "type": "embeddings",
        "field": "content",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": provider.url,
        },
    }
    if chunked:
        index["chunker"] = {
            "provider": "antfly",
            "model": "fixed-bert-tokenizer",
            "store_chunks": True,
            "text": {"target_tokens": 4, "overlap_tokens": 1, "separator": " "},
        }
    return index


def _create_generated_index(session, api, table, provider, *, chunked):
    index = {
        "name": "generated",
        **_generated_index_definition(provider, chunked=chunked),
    }
    assert_created_index(
        _check_response(
            session.post(
                f"{api}/tables/{table}/indexes/generated",
                json=index,
                timeout=30,
            )
        ),
        "generated",
        "embeddings",
    )


def _generated_chunks(session, apis, table, keys, documents):
    # The documents endpoint is a read. On an explicitly retryable 503,
    # discard the entire sample, including any already observed peer rows.
    sample = partial(
        _sample_generated_chunks, session, tuple(apis), table, tuple(keys), documents
    )
    observed = wait_until(sample, timeout_s=30, interval_s=0.25)
    assert observed is not None, "generated chunks unavailable after voter handoff"
    return observed


def _sample_generated_chunks(session, apis, table, keys, documents):
    observed = {}
    for api in apis:
        for key in keys:
            response = session.post(
                f"{api}/tables/{table}/documents",
                json={
                    "from": key,
                    "to": f"{key};",
                    "inclusive_from": True,
                    "fields": ["_chunks"],
                },
                timeout=10,
            )
            response.raise_for_status()
            (row,) = [
                json.loads(line) for line in response.text.splitlines() if line.strip()
            ]
            chunks = row["_chunks"]["generated_chunks"]
            assert len(chunks) >= 2
            assert documents[key]["content"].split()[0] in json.dumps(chunks)
            assert observed.setdefault(key, chunks) == chunks
    return observed


@pytest.mark.parametrize(
    "fault", ["retry", "forbidden", "unmarked", "different_chunks"]
)
def test_generated_chunk_observations_require_complete_sample(fault):
    from unittest.mock import Mock

    def reply(status, body):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    def row(text):
        return reply(200, {"_chunks": {"generated_chunks": ["first", text]}})

    session = Mock()
    second = {
        "retry": reply(503, {"retryable": True}),
        "forbidden": reply(403, {"retryable": True}),
        "unmarked": reply(503, {"retryable": False}),
        "different_chunks": row("different"),
    }[fault]
    session.post.side_effect = [row("previous"), second, row("next"), row("next")]

    def read():
        return _generated_chunks(
            session, iter(["a", "b"]), "docs", iter(["k"]), {"k": {"content": "first"}}
        )

    if fault == "retry":
        assert read() == {"k": ["first", "next"]}
        assert [call.args[0] for call in session.post.call_args_list] == [
            f"{api}/tables/docs/documents" for api in ("a", "b", "a", "b")
        ]
    else:
        with pytest.raises(
            AssertionError if fault == "different_chunks" else requests.HTTPError
        ):
            read()
        assert session.post.call_count == 2


def _exercise_generated_vectors(cluster, session, provider, *, chunked):
    table = f"generated_{time.time_ns()}"
    _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert topology is not None, cluster.debug_logs()
    (group,) = topology[1]
    _create_generated_index(
        session, cluster.data_api_urls[0], table, provider, chunked=chunked
    )
    last_status = {}

    def ready(api):
        try:
            response = session.get(f"{api}/tables/{table}/indexes/generated", timeout=5)
        except (requests.Timeout, requests.ConnectionError) as error:
            # Retry only the status read within the existing readiness deadline.
            last_status[api] = {"status_read": type(error).__name__}
            return None
        if response.status_code in (404, 409, 503):
            return None
        body = _check_response(response)
        status = body.get("status") or {}
        last_status[api] = {
            name: status.get(name)
            for name in (
                "backfill_state",
                "backfill_progress",
                "enrichment_runtime",
                "replay_applied_sequence",
                "replay_target_sequence",
                "projection_checkpoint_status",
                "projection_checkpoint_applied_sequence",
                "dense_publish_pending",
                "dense_vector_projection_pending",
                "catch_up_active",
                "replay_catch_up_required",
                "readiness_state",
                "source_coverage",
                "publication",
                "milestones",
                "query_visibility",
            )
        }
        return ready_index_status(body, until="complete", require_query_fresh=True)

    def check(keys, documents):
        _assert_group_local_rows(cluster, topology, documents)
        for api in cluster.data_api_urls:
            if not wait_until(lambda: ready(api), timeout_s=45):
                pytest.fail(
                    f"{api} {provider.stats()} {last_status.get(api)}\n{cluster.debug_logs()}"
                )
        _check_vector_probes(
            cluster,
            session,
            table,
            [
                ("generated", [1.0, 0.0, 0.0], keys[0]),
                ("generated", [0.0, 1.0, 0.0], keys[1]),
            ],
        )
        if not chunked:
            return None
        return _generated_chunks(session, cluster.data_api_urls, table, keys, documents)

    def verify(binary, primary, owner, ring):
        return verify_dense_postings(binary, primary, owner, ring, "generated")

    keys = (secrets.token_hex(24), secrets.token_hex(24))
    markers = _retained_row_markers(dict(enumerate(keys)))
    for api in cluster.data_api_urls:
        assert wait_until(lambda: ready(api), timeout_s=45), cluster.debug_logs()
    previous = None
    for order in (keys, keys[::-1]):
        prior_successes = provider.stats()["successful_requests"]
        provider.allow_all_requests()
        docs = {
            key: {
                "content": (word + " body ") * 5 + word + " tail",
                "title": secrets.token_hex(24),
            }
            for key, word in zip(order, ("alpha", "beta"), strict=True)
        }
        for row in docs.values():
            markers.extend(_retained_row_markers(row))
        batch = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=docs,
            sync_level="write" if order == keys else "full_index",
        )
        assert batch is not None and batch["inserted"] == 2, cluster.debug_logs()
        chunks = check(order, docs)
        provider.deny_requests()
        cut = provider.stats()
        assert cut["successful_requests"] > prior_successes
        previous = _restart_index_voters(
            cluster, group, markers, verify, rotate=True, previous=previous
        )
        assert check(order, docs) == chunks
        if order == keys:
            # Either backend can append a posting coverage record during
            # projection catch-up. Reopen once more to fence that tail before
            # requiring exact committed extents on every replica.
            previous = _restart_index_voters(
                cluster, group, markers, verify, rotate=False, previous=previous
            )
            assert check(order, docs) == chunks
            # Inspect the recovered generation with the successor rings
            # while the embedding provider still rejects all work.
            previous = _restart_index_voters(
                cluster,
                group,
                markers,
                verify,
                rotate=False,
                previous=previous,
                audit_vectors=True,
            )
            assert check(order, docs) == chunks
        assert provider.stats() == cut
        for log in (*cluster.metadata_log_paths, *cluster.data_log_paths):
            assert not contains_marker(log, markers), log


def _create_external_index(cluster, session, table, name, settings):
    def submit(remaining):
        response = session.post(
            f"{cluster.data_api_urls[0]}/tables/{table}/indexes/{name}",
            json={"name": name, "type": "embeddings", "external": True, **settings},
            timeout=remaining,
        )
        response.raise_for_status()
        return response

    response = retry_index_creation(submit, timeout_s=30)
    assert_created_index(_check_response(response), name, "embeddings")


def _check_vector_probes(
    cluster,
    session,
    table,
    probes,
    *,
    apis=None,
    fixture_seed=None,
    previous_hits=None,
    retired_sources=(),
    timeout_s=45,
    loaded_profiles=None,
    replay_offsets=None,
):
    def replay():
        return [
            _replay_observation(path, (replay_offsets or {}).get(path, 0))
            for path in getattr(cluster, "data_log_paths", ())
        ]

    def matches(api, name, vector, expected, observations):
        try:
            if loaded_profiles is not None:
                # Missing content still needs a durable skip from the
                # generated producer. A routed vector query waits on the
                # same publication. Poll its coverage before ranking.
                status = session.get(
                    f"{api}/tables/{table}/indexes/generated", timeout=5
                )
                if status.status_code in (404, 409, 503):
                    observations.append(("coverage", status.status_code))
                    return False
                coverage = _check_response(status)["status"].get("coverage") or {}
                fields = ("source_total", "covered", "skipped", "produced")
                counts = tuple(
                    value if type(value := coverage.get(field)) is int else None
                    for field in fields
                )
                if counts != (loaded_profiles,) * 3 + (0,):
                    observations.append(("coverage", counts))
                    return False
            response = session.post(
                f"{api}/tables/{table}/query",
                json={"embeddings": {name: vector}, "indexes": [name], "limit": 2},
                timeout=5,
            )
        except (requests.Timeout, requests.ConnectionError) as exc:
            # The bounded poll may retry this read across a leader change.
            observations.append(type(exc).__name__)
            return False
        if response.status_code in (404, 409, 503):
            observations.append(response.status_code)
            return False
        if response.status_code >= 500:
            pytest.fail(
                f"vector query failed with HTTP {response.status_code}, "
                f"{loaded_profiles=}, replay={replay()}"
            )
        (result,) = _check_response(response)["responses"]
        assert not result.get("error"), f"vector recovery query failed for {name}"
        hits = result["hits"]["hits"]
        if name == "terms":
            # Every term in this fixture has at most one live posting.
            if [hit["_id"] for hit in hits] == ([] if expected is None else [expected]):
                return True
            observations.append(
                f"unexpected sparse result count or identity ({len(hits)})"
            )
            return False
        if retired_sources and any(_source_id(hit) in retired_sources for hit in hits):
            observations.append("retired source in ranking")
            return False
        if hits and _source_id(hits[0]) == expected:
            return True
        # Record rank and score without logging document keys or vectors.
        rank = next(
            (i for i, hit in enumerate(hits, 1) if _source_id(hit) == expected), None
        )
        previous = (previous_hits or {}).get(name)
        stale = previous is not None and bool(hits) and _source_id(hits[0]) == previous
        observations.append((rank, stale, tuple(hit.get("_score") for hit in hits)))
        return False

    if apis is None:
        apis = cluster.data_api_urls
    for api in apis:
        for name, vector, expected in probes:
            observations = []
            if not wait_until(
                lambda: matches(api, name, vector, expected, observations),
                timeout_s=timeout_s,
            ):
                pytest.fail(
                    f"{api} {name} {fixture_seed=} {loaded_profiles=} rank, previous winner, scores "
                    f"{observations[-8:]}, replay={replay()}"
                )


def test_vector_probe_reports_server_error_without_retry_or_payload(tmp_path):
    from types import SimpleNamespace

    log = tmp_path / "data.log"
    log.write_bytes(
        b"public table query execution failed table=private err=error.InternalFailure\n"
        b"public table query read failed table=private err=error.FileNotFound attempt=2\n"
        b"unrelated query failed err=error.PrivateData\n"
    )
    calls = []

    def post(*args, **kwargs):
        calls.append(True)
        return SimpleNamespace(status_code=500, text="private response")

    with pytest.raises(pytest.fail.Exception, match="HTTP 500") as caught:
        _check_vector_probes(
            SimpleNamespace(data_api_urls=["api"], data_log_paths=[log]),
            SimpleNamespace(post=post),
            "private",
            [("profiles", [0.0], "private key")],
        )
    assert len(calls) == 1
    message = str(caught.value)
    assert "private" not in message.lower()
    assert "query_failed_InternalFailure" in message
    assert "query_failed_FileNotFound" in message


def test_mixed_profile_probe_waits_for_skip_coverage_then_checks_rank(monkeypatch):
    from types import SimpleNamespace

    calls = []

    def response(payload):
        reply = requests.Response()
        reply.status_code = 200
        reply._content = json.dumps(payload).encode()
        return reply

    def status(url, *, timeout):
        assert url.endswith("/indexes/generated")
        calls.append("status")
        count = 31 if len(calls) == 1 else 32
        return response(
            {
                "status": {
                    "coverage": dict(
                        source_total=32, covered=count, skipped=count, produced=0
                    )
                }
            }
        )

    def rank(url, *, json, timeout):
        assert url.endswith("/query") and json["indexes"] == ["profiles"]
        calls.append("rank")
        return response({"responses": [{"hits": {"hits": [{"_id": "expected"}]}}]})

    def poll(fn, *, timeout_s):
        assert timeout_s == 120
        assert not fn() and calls == ["status"]
        return fn()

    monkeypatch.setitem(_check_vector_probes.__globals__, "wait_until", poll)
    _check_vector_probes(
        SimpleNamespace(data_api_urls=["api"]),
        SimpleNamespace(get=status, post=rank),
        "table",
        [("profiles", [0.0], "expected")],
        timeout_s=120,
        loaded_profiles=32,
    )
    assert calls == ["status", "status", "rank"]


@pytest.mark.parametrize(
    "retired",
    [{"_id": "old"}, {"_id": "chunk", "hierarchy": {"parent_doc_key": "old"}}],
)
def test_mixed_profile_probe_rejects_retired_runner_up(monkeypatch, retired):
    from types import SimpleNamespace

    hits = [{"_id": "current"}, retired]

    def rank(*args, **kwargs):
        reply = requests.Response()
        reply.status_code = 200
        reply._content = json.dumps({"responses": [{"hits": {"hits": hits}}]}).encode()
        return reply

    def poll(fn, *, timeout_s):
        assert not fn()
        hits[1] = {"_id": "other"}
        return fn()

    monkeypatch.setitem(_check_vector_probes.__globals__, "wait_until", poll)
    _check_vector_probes(
        SimpleNamespace(data_api_urls=["api"]),
        SimpleNamespace(post=rank),
        "table",
        [("profiles", [0.0], "current")],
        retired_sources={"old"},
    )


def _verify_vector_files(binary, primary, owner, ring, *additional):
    verify_index_lsm(binary, primary, owner, ring, "terms", "sparse")
    return verify_dense_postings(binary, primary, owner, ring, "dense", *additional)


def _wait_vector_files(cluster, groups, *, released_writer=None):
    # A released Raft source can serve a complete range before all followers
    # flush its files. Require both indexes on the same replica for every
    # range. Current writers and recipients must publish on all replicas.
    source = released_writer is not None and os.path.samefile(
        cluster.cli_binary, released_writer
    )
    ready = any if source else all

    def published(primary):
        return any(primary.rglob("posting-segments/CURRENT")) and (
            any(primary.rglob("indexes/terms/wal/*.log"))
            or any(primary.rglob("indexes/terms/runs/*.tbl"))
        )

    for group in groups:
        primaries = {
            node: cluster.data_volumes[node - 4]
            / f"data-{node}-replicas/group-{group}/table-db"
            for node in cluster.data_node_ids
        }
        assert primaries
        if source:
            assert all(not (p / "directory.key").exists() for p in primaries.values())
        assert wait_until(
            lambda: ready(published(p) for p in primaries.values()),
            timeout_s=45,
            interval_s=0.25,
        ), (
            group,
            {
                node: [
                    str(p.relative_to(primary))
                    for p in primary.rglob("*")
                    if "terms" in str(p) or "posting" in str(p)
                ]
                for node, primary in primaries.items()
            },
        )


def test_released_index_coverage_is_scoped_to_each_source_range(tmp_path, monkeypatch):
    from types import SimpleNamespace

    # Exercise the readiness predicate once per range without real polling.
    monkeypatch.setitem(
        _wait_vector_files.__globals__, "wait_until", lambda fn, **kwargs: fn()
    )
    released, current = tmp_path / "released", tmp_path / "candidate"
    released.touch()
    current.touch()
    cluster = SimpleNamespace(
        cli_binary=released, data_volumes=[tmp_path] * 2, data_node_ids=(4, 5)
    )

    def add(node, group, *, dense=False, sparse=False):
        primary = tmp_path / f"data-{node}-replicas/group-{group}/table-db"
        if dense:
            posting = primary / "indexes/dense/posting-segments/CURRENT"
            posting.parent.mkdir(parents=True, exist_ok=True)
            posting.touch()
        if sparse:
            wal = primary / "indexes/terms/wal/1.log"
            wal.parent.mkdir(parents=True, exist_ok=True)
            wal.touch()

    add(4, 1, dense=True, sparse=True)
    add(4, 2, dense=True)
    add(5, 2, sparse=True)
    with pytest.raises(AssertionError):
        _wait_vector_files(cluster, (1, 2), released_writer=released)
    add(5, 2, dense=True)
    _wait_vector_files(cluster, (1, 2), released_writer=released)
    cluster.cli_binary = current
    with pytest.raises(AssertionError):
        _wait_vector_files(cluster, (1, 2), released_writer=released)
    add(4, 2, sparse=True)
    add(5, 1, dense=True, sparse=True)
    _wait_vector_files(cluster, (1, 2), released_writer=released)


def _audit_vector_snapshot(cluster, session, group, table):
    work = cluster.root
    location = work / "vector-snapshot"
    backup_id = "vector-snapshot"
    backup = _create_native_archive(
        cluster,
        session,
        {
            "backup_id": backup_id,
            "location": _file_location(location),
            "connection": BACKUP_CONNECTION,
            "format": "native",
            "table_names": [table],
        },
    )
    assert backup["status"] == "completed", backup
    (entry,) = json.loads(
        (location / f"{backup_id}-cluster-metadata.json").read_text()
    )["tables"]
    (shard,) = json.loads(
        (location / f"{entry['table_backup_id']}-metadata.json").read_text()
    )["shards"]
    snapshot = (location / shard["snapshot_path"]).resolve()
    primary = snapshot / "primary-lsm"
    key = (primary / "directory.key").read_bytes()
    owners = []
    for node in cluster.data_node_ids:
        root = cluster.root / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        store, owner = _table_directory_stores(root, group, identity, cluster.backend)[
            0
        ]
        if (store / "directory.key").read_bytes() == key:
            owners.append(owner)
    (owner,) = owners
    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    scripts = REPO_ROOT.parent / "scripts"
    candidate = subprocess.run(
        [
            sys.executable,
            "-B",
            scripts / "collect_vector_inventory.py",
            "--sealed-indexes",
            "--primary",
            primary,
            "--owner",
            owner,
            "--antfly",
            cluster.cli_binary,
            "--keyring",
            ring,
            "--recovery-profile",
            "original",
        ],
        capture_output=True,
        timeout=90,
    )
    assert candidate.returncode == 0, candidate.stderr
    copies = json.loads(candidate.stdout)["copies"]
    assert {"exact_vector", "hbc_posting"} <= {row.get("kind") for row in copies}
    assert "sparse" in {row.get("lsm_scope") for row in copies}
    (posting,) = [
        row
        for row in copies
        if row["format"] == "directory_index_control" and row["kind"] == "hbc_posting"
    ]
    authority = Path(posting["path"]).with_name("AUTHORITY")
    assert posting["authority_sha256"] == file_sha256(authority).hex()
    assert {
        Path(row["path"]) for row in copies if row.get("kind") == "exact_vector_block"
    } == set((snapshot / "indexes/vector-blocks").glob("*.afvb"))
    inventory = work / "vector-snapshot.json"
    inventory.write_bytes(candidate.stdout)
    profiles = work / "vector-snapshot-profiles.json"
    profiles.write_text(json.dumps({"original": {"keyring": str(ring)}}))
    retiring = json.loads(ring.read_text())["active"]
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            scripts / "verify_retained_backup_keys.py",
            inventory,
            "--antfly",
            cluster.cli_binary,
            "--directory-envelope-root",
            snapshot,
            "--retiring-key",
            retiring,
            "--keyring-profiles",
            profiles,
            "--require-key-descriptors",
        ],
        capture_output=True,
        timeout=120,
    )
    assert result.returncode == 1, (result.stderr, result.stdout[:512])
    report = json.loads(result.stdout)
    assert all(row["status"] == "requires_key" for row in report["copies"])
    _check_voter_fleet(inventory, [snapshot], report, [retiring], 1)


def _exercise_encrypted_vectors(cluster, session, admission):
    preexisting = admission == "backfill"
    table = f"vectors_{time.time_ns()}"
    # Seed only synthetic documents and vectors. Cluster keys and volume
    # credentials continue to use independent randomness on every run.
    seed = int(os.environ.get("ANTFLY_VECTOR_FIXTURE_SEED", secrets.randbits(64)))
    fixture = random.Random(seed)
    keys = [fixture.randbytes(24).hex() for _ in range(2)]
    dense = [fixture.randrange(1, 1024) / 1024 for _ in range(16)]
    opposite = [-value for value in dense]
    markers = _retained_row_markers(dict(enumerate(keys)))
    markers.extend(struct.pack("<16f", *row) for row in (dense, opposite))
    _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    )
    assert topology is not None, cluster.debug_logs()
    (group,) = topology[1]

    # Cross the 64-artifact coverage accounting boundary. Remove one
    # backfilled row after the first cold reopen, leaving the top hits intact.
    extras = [fixture.randbytes(24).hex() for _ in range(65)] if preexisting else []
    expected = len(keys) + len(extras)

    def write(order):
        docs = {
            order[0]: {
                "title": "alpha",
                "_embeddings": {"dense": dense, "terms": {"22": 1.5}},
            },
            order[1]: {
                "title": "beta",
                "_embeddings": {"dense": opposite, "terms": {"11": 2.0}},
            },
        }
        if order == keys:
            for i, key in enumerate(extras):
                docs[key] = {
                    "title": f"background {i}",
                    "_embeddings": {
                        "dense": [*opposite[:-1], (i + 1) / 1024],
                        "terms": {str(100 + i): 1.0},
                    },
                }
        if preexisting:
            # Equal dimensions and opposite winners expose a swapped index
            # after backfill, key rotation or replay of an overwrite.
            for key, doc in docs.items():
                doc["_embeddings"]["alternate"] = dense if key == order[1] else opposite
        batch = _batch_cluster_docs_when_writable(
            cluster, session, table, inserts=docs, sync_level="full_index"
        )
        assert batch is not None and batch["inserted"] == len(docs), (
            cluster.debug_logs()
        )

    last_status = {}

    def ready(api, name):
        try:
            response = session.get(f"{api}/tables/{table}/indexes/{name}", timeout=5)
        except (requests.Timeout, requests.ConnectionError):
            return None
        if response.status_code in (404, 409, 503):
            return None
        last_status[api, name] = _check_response(response)
        status = ready_index_status(
            last_status[api, name], until="complete", require_query_fresh=True
        )
        if status and admission != "resident":
            coverage = status["source_coverage"]
            if (
                not coverage["complete"]
                or coverage["total"] != expected
                or coverage["covered"] != expected
                or coverage["pending"] != 0
                or status["coverage"]["produced"] != expected
            ):
                return None
        return status

    def wait_complete(name):
        for api in cluster.data_api_urls:
            if not wait_until(lambda: ready(api, name), timeout_s=45, interval_s=0.5):
                pytest.fail(
                    f"index {name} not published at {api} {last_status.get((api, name))}\n{cluster.debug_logs()}"
                )

    if admission == "immediate":
        # Write after catalog acceptance, without waiting for local activation.
        _create_external_index(
            cluster, session, table, "dense", {"dimension": len(dense)}
        )
        _create_external_index(cluster, session, table, "terms", {"sparse": True})
    elif admission == "resident":
        _create_external_index(cluster, session, table, "terms", {"sparse": True})
        wait_complete("terms")
        if cluster.backend == "raft":
            _create_external_index(
                cluster, session, table, "dense", {"dimension": len(dense)}
            )
            wait_complete("dense")
        # Cluster readiness is routed. Require each local catalog to install
        # its empty generation before exercising steady-state writes.
        for node in cluster.data_node_ids:
            primary = cluster.root / f"data-{node}-replicas/group-{group}/table-db"
            assert wait_until(
                lambda: (
                    (primary / "indexes/terms/wal.protection").is_file()
                    and (
                        cluster.backend != "raft"
                        or any(primary.rglob("posting-segments/CURRENT"))
                    )
                ),
                timeout_s=45,
                interval_s=0.25,
            ), (node, cluster.debug_logs())
    write(keys)
    _assert_group_local_rows(
        cluster, topology, {keys[0]: {"title": "alpha"}, keys[1]: {"title": "beta"}}
    )
    if preexisting or (admission == "resident" and cluster.backend == "quepaxa"):
        _create_external_index(
            cluster, session, table, "dense", {"dimension": len(dense)}
        )
    if preexisting:
        _create_external_index(cluster, session, table, "terms", {"sparse": True})
        _create_external_index(
            cluster, session, table, "alternate", {"dimension": len(dense)}
        )
    wait_complete("dense")
    wait_complete("terms")

    def check(order):
        if admission != "resident":
            # Replaying a repair or an overwrite must not double-count
            # the same source or lose its marker at a cold reopen.
            wait_complete("dense")
            wait_complete("terms")
        documents = {order[0]: {"title": "alpha"}, order[1]: {"title": "beta"}}
        probes = [
            ("dense", dense, order[0]),
            ("terms", {"indices": [11], "values": [1.0]}, order[1]),
            ("terms", {"indices": [22], "values": [1.0]}, order[0]),
        ]
        if preexisting:
            wait_complete("alternate")
            probes.append(("alternate", dense, order[1]))
        if extras:
            # The deleted row has a unique sparse term. Check the adjacent
            # live term too so an empty index cannot pass a deletion check.
            deleted = order != keys
            documents[extras[0]] = None if deleted else {"title": "background 0"}
            documents[extras[1]] = {"title": "background 1"}
            for offset in (0, 1):
                probes.append(
                    (
                        "terms",
                        {"indices": [100 + offset], "values": [1.0]},
                        None if deleted and offset == 0 else extras[offset],
                    )
                )
        _assert_group_local_rows(cluster, topology, documents)

        _check_vector_probes(
            cluster,
            session,
            table,
            probes,
            fixture_seed=seed,
            previous_hits={"dense": keys[0], "alternate": keys[1]}
            if order != keys
            else None,
        )

    previous = None
    for order in (keys, keys[::-1]):
        if previous is not None:
            if extras:
                _batch_cluster_docs_when_writable(
                    cluster,
                    session,
                    table,
                    deletes=(extras[0],),
                    sync_level="full_index",
                )
                expected -= 1
            write(order)
        check(order)
        _wait_vector_files(cluster, (group,))
        if admission == "resident" and previous is None:
            _audit_vector_snapshot(cluster, session, group, table)
        previous = _restart_index_voters(
            cluster,
            group,
            markers,
            _verify_vector_files,
            audit_vectors=admission == "resident" and previous is None,
            rotate=preexisting,
            previous=previous,
            additional_postings=("alternate",) if preexisting else (),
        )
        check(order)
        if admission in ("resident", "backfill") and order == keys:
            previous = _restart_index_voters(
                cluster,
                group,
                markers,
                _verify_vector_files,
                audit_vectors=True,
                rotate=False,
                previous=previous,
                additional_postings=("alternate",) if preexisting else (),
            )
            check(order)


@_replication_backends(protect_quepaxa_replica=True)
def test_three_by_three_automatically_admits_online_document_merge(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    cluster = three_by_three_backup_cluster
    if cluster.backend != "quepaxa":
        _exercise_online_document_merge(cluster)
        return

    _exercise_encrypted_document_merge(cluster)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(data_voters=5, protect_quepaxa_replica=True, owner_volume=True)],
    indirect=True,
)
def test_encrypted_five_voter_merge_recovers_full_text(
    three_by_three_backup_cluster, secondary_index_recovery
):
    with secondary_index_recovery(three_by_three_backup_cluster):
        _exercise_encrypted_document_merge(three_by_three_backup_cluster)


def _document_term_matches(session, api_url, table, term, expected, observations):
    try:
        response = session.post(
            f"{api_url}/tables/{table}/query",
            json={
                "full_text_search": {"match": {"field": "title", "text": term}},
                "limit": 8,
            },
            timeout=5,
        )
    except requests.Timeout:
        # Retry this read within the existing convergence deadline. An
        # unavailable voter must never count as an empty search result.
        observations["timeout"] = observations.get("timeout", 0) + 1
        return False
    if response.status_code in (404, 409, 503):
        status = f"HTTP {response.status_code}"
    else:
        replies = _check_response(response)["responses"]
        assert len(replies) == 1
        ids = [hit["_id"] for hit in replies[0]["hits"]["hits"]]
        total = replies[0]["hits"]["total"]["value"]
        if ids == expected and total == len(expected):
            return replies[0]["hits"]
        status = f"expected {expected}, got {ids} with total {total}"
    observations[status] = observations.get(status, 0) + 1
    return False


def _assert_document_terms(
    cluster, session, table, voters, terms, documents, *, equal_scores=False
):
    scores = []
    for index in voters:
        api_url = cluster.data_api_urls[index]
        for term in terms:
            expected = [key for key, row in documents.items() if row["title"] == term]
            observations = {}
            result = wait_until(
                partial(
                    _document_term_matches,
                    session,
                    api_url,
                    table,
                    term,
                    expected,
                    observations,
                ),
                timeout_s=30,
            )
            assert result, (
                f"voter {index}, expected {len(expected)} hits, {observations}\n{cluster.debug_logs()}"
            )
            if equal_scores and expected:
                scores.append(result["hits"][0]["_score"])
    if equal_scores:
        # Each title is a single unique term in one equal-length field.
        # A retained posting counted in both ranges changes its global IDF.
        expected_idf = math.log((len(documents) + 1) / 1.5)
        assert scores and scores == pytest.approx([expected_idf] * len(scores))


def _exercise_encrypted_document_merge(cluster):
    terms = [secrets.token_hex(24) for _ in range(4)]
    documents = {
        "0:large": {"title": terms[0], "payload": "x" * (2 * 1024 * 1024)},
        "0:small": {"title": terms[1]},
        "8:base": {"title": terms[2]},
        "z:untouched": {"title": terms[3]},
    }
    table = _exercise_online_document_merge(cluster, documents=documents)
    merged = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=2),
        timeout_s=90,
        interval_s=0.5,
    )
    assert merged is not None, cluster.debug_logs()

    all_voters = tuple(range(len(cluster.data_procs)))
    first = (0, 1, 2)
    laggards = all_voters[3:]
    stores = None

    def audit():
        nonlocal stores
        markers = [term.encode() for term in terms]
        observed = _assert_table_protection(
            cluster,
            merged[1],
            markers + [base64.b64encode(marker) for marker in markers],
            full_text=True,
        )
        if stores is None:
            stores = observed
        else:
            assert observed == stores

    def cold_reopen(voters):
        cluster.restart_cold_majority(
            metadata=False, voters=voters, inspect_stopped=audit
        )
        _assert_group_local_rows(cluster, merged, documents, voters=voters)
        verify_index(voters)

    def verify_index(voters):
        _assert_document_terms(cluster, session, table, voters, terms, documents)

    with requests.Session() as session:
        verify_index(all_voters)
        cluster.assert_processes_alive()
        cold_reopen(first)
        # Rewrite a former donor row and the untouched range in one batch.
        # Retired terms must stay absent even after reopening old generations.
        updates = {}
        for key in ("0:small", "z:untouched"):
            terms.append(secrets.token_hex(24))
            updates[key] = {"title": terms[-1]}
        _batch_cluster_docs_when_writable(
            cluster, session, table, inserts=updates, offline_data=laggards
        )
        documents.update(updates)
        verify_index(first)
        cluster.assert_processes_alive(offline_data=laggards)
        if laggards:
            # Only one voter overlaps the committing majority. Require both
            # laggards to catch up locally before the full roster restarts.
            cold_reopen((first[-1], *laggards))
            cluster.assert_processes_alive(offline_data=first[:-1])
        cold_reopen(all_voters)


def _assert_group_local_rows(
    cluster, topology, documents, *, voters=None, consistency="stale", rosters=None
):
    _assert_local_rows_at(
        cluster,
        cluster.last_metadata_snapshots[0],
        cluster.data_urls,
        topology,
        documents,
        voters=voters,
        rosters=rosters,
        consistency=consistency,
    )


def test_local_recovery_reads_refresh_service_identity(monkeypatch):
    from types import SimpleNamespace

    attempts = []
    credentials = iter(("first", "retry", "next-row"))

    def get(_session, url, *, headers, params, timeout):
        attempts.append((url.rsplit("/", 1)[1], headers["Authorization"]))
        assert params == {"read_consistency": "stale"}
        if len(attempts) == 1:
            raise requests.ReadTimeout()
        return SimpleNamespace(status_code=200, json=lambda: {"value": "ok"})

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setitem(
        globals(),
        "internal_service_headers",
        lambda: {"Authorization": next(credentials)},
    )
    _assert_local_rows_at(
        SimpleNamespace(debug_logs=lambda: ""),
        {
            "tables": [{"table_id": 1, "name": "physical"}],
            "ranges": [
                {"table_id": 1, "group_id": 2, "start_key": "", "end_key": None}
            ],
        },
        ["http://replica"],
        (1, {2}),
        {"a": {"value": "ok"}, "b": {"value": "ok"}},
        timeout_s=2,
    )
    assert attempts == [("a", "first"), ("a", "retry"), ("b", "next-row")]


# Only fixed error and rejection names can leave a recovery log. Producer
# names and table names on these lines may contain tenant data.
_REPLAY_CAUSES = {
    "apply_deferred": frozenset(
        b"RaftApplyWriterUnavailable WriterLocked StorageOwnerAdmissionPending "
        b"ArtifactCatalogDrift RetainedEffectsFull HistoryFull RowPolicyReadersActive "
        b"OnlineSourcePinPending StorageBusy StorageReadTemporarilyUnavailable "
        b"ResourceBudgetExceeded NoSpaceLeft DiskQuota RestoreProjectionCatchUpPending "
        b"PersistentDescriptorAdmissionExhausted StorageDescriptorPressure "
        b"ProcessFdQuotaExceeded SystemFdQuotaExceeded".split()
    ),
    "publication_deferred": frozenset(
        b"NotLeader ArtifactCatalogDrift ResourceLimitExceeded Canceled InvalidBatchRequest".split()
    ),
    "publication_rejected": frozenset(
        b"stale_source stale_catalog sealed_source invalid_output baseline_pending "
        b"graph_cycle graph_constraint_capacity graph_constraint_pending".split()
    ),
}


def _replay_observation(path, offset=0):
    """Report replica progress without returning document keys or log payloads."""
    counts = {}
    with path.open("rb") as stream:
        stream.seek(offset)
        for line in stream:
            if b"QuePaxa follower stopped group=" in line:
                event = "follower_stopped"
            elif b"err=ApplicationRecoveryRequired" in line:
                event = "recovery_required"
            elif b"antfly_stall_owner_open " in line and b" phase=begin " in line:
                event = (
                    "historical_open"
                    if b" historical_apply=true " in line
                    else "serving_open"
                )
            elif b"antfly_stall_owner_close " in line and b" phase=begin " in line:
                event = "owner_close"
            elif b"antfly_stall_point " in line:
                event = "point_error"
                for phase in ("owner_admission", "read_barrier", "kernel_lookup"):
                    if f" phase={phase} ".encode() in line:
                        event = phase
                        break
            elif b"data raft owner retry " in line:
                event = "owner_retry"
                for flag in ("refresh", "contended", "same_group"):
                    if f" {flag}=true ".encode() in line:
                        counts[flag] = counts.get(flag, 0) + 1
            elif b"data raft document apply deferred " in line:
                event = "apply_deferred"
                if match := re.search(rb" index=([0-9]{1,20}) ", line):
                    index = int(match[1])
                    counts.setdefault("first_deferred_index", index)
                    counts["last_deferred_index"] = index
            elif (
                b"public table query read failed " in line
                and b"EnrichmentRetryInProgress" in line
            ):
                event = "enrichment_pending"
            elif match := re.search(
                rb"public table query (?:execution |read )?failed table=\S+ "
                rb"err=error\.([A-Z][A-Za-z0-9]{0,70})(?: attempt=[0-9]+)?\s*$",
                line,
            ):
                event = "query_failed_" + match[1].decode("ascii")
            elif b"dense replay target advance deferred " in line:
                event = "dense_pending"
                index = re.search(rb" index=(generated|profiles)(?:\s|$)", line)
                if index:
                    name = index[1].decode("ascii")
                    reason = (
                        "unavailable"
                        if b"unavailable materialized coverage" in line
                        else "pending"
                    )
                    label = f"{name}_{reason}"
                    counts[label] = counts.get(label, 0) + 1
                if match := re.search(
                    rb" indexed=([0-9]{1,20}) expected_docs=([0-9]{1,20})\b", line
                ):
                    counts["last_indexed"], counts["last_expected"] = map(
                        int, match.groups()
                    )
                    if index:
                        progress = (int(match[1]), int(match[2]))
                        counts.setdefault(f"{name}_first", progress)
                        counts[f"{name}_last"] = progress
            elif b"antfly_stall_owner_progress " in line:
                if match := re.search(
                    rb" generation=(\d{1,20}) index=(generated|profiles) "
                    rb"applied=(\d{1,20}) target=(\d{1,20}) at_ns=(\d{1,20})\b",
                    line,
                ):
                    name = match[2].decode("ascii")
                    counts[f"{name}_owner"] = tuple(int(match[i]) for i in (1, 3, 4, 5))
                continue
            elif b"antfly_stall_graph " in line:
                if match := re.search(
                    rb" barrier=(\d{1,20}) group=\d{1,20} phase=(begin|quorum|visible|failed) at_ns=(\d{1,20})\s*$",
                    line,
                ):
                    phase = match[2].decode("ascii")
                    counts[f"graph_{phase}"] = (int(match[1]), int(match[3]))
                continue
            elif b"antfly_stall_visibility " in line:
                if match := re.search(
                    rb" group=\d{1,20} generation=(\d{1,20}) cut=([012]) sequence=(\d{1,20}) "
                    rb"slices=(\d{1,20}) at_ns=(\d{1,20})\s*$",
                    line,
                ):
                    counts["visibility"] = tuple(map(int, match.groups()))
                continue
            elif b"antfly_stall_leann " in line:
                if match := re.search(
                    rb" ordinal=(\d{1,20}) target=(\d{1,20}) oldest=(\d{1,20}) "
                    rb"dirty=(\d{1,20}) awaiting=(\d{1,20}) applied=(\d{1,20}) at_ns=(\d{1,20})\s*$",
                    line,
                ):
                    counts["leann"] = tuple(map(int, match.groups()))
                continue
            elif match := re.search(
                rb"(?:storage-owner|local) query failed operation=[0-9]{1,20} "
                rb"provider_error=([A-Z][A-Za-z0-9]{0,70}) hash=[a-f0-9]{1,64}\s*$",
                line,
            ):
                counts["provider_error"] = match[1].decode("ascii")
                continue
            elif match := re.search(
                rb"storage owner returned undeclared error err=([A-Z][A-Za-z0-9]{0,70})\s*$",
                line,
            ):
                counts["storage_owner_error"] = match[1].decode("ascii")
                continue
            elif match := re.search(
                rb"internal group query failed group=[0-9]{1,20} err=([A-Z][A-Za-z0-9]{0,70})\s*$",
                line,
            ):
                counts["group_query_error"] = match[1].decode("ascii")
                continue
            elif b"antfly_stall_dense " in line:
                if match := re.search(
                    rb" query=(\d{1,20}) group=\d{1,20} phase=(read_gate|encode|"
                    rb"owner_admission|load_descriptor|acquire_descriptor|"
                    rb"kernel_query|kernel_error|returned|error) at_ns=(\d{1,20})\b",
                    line,
                ):
                    counts["dense_query"] = (
                        int(match[1]),
                        match[2].decode("ascii"),
                        int(match[3]),
                    )
                    # Keep only the latest static error tag. A later query
                    # may succeed before the failed probe is reported.
                    if match[2] in (b"error", b"kernel_error") and (
                        tag := re.fullmatch(
                            rb" err=([A-Z][A-Za-z0-9]{0,70})\s*", line[match.end() :]
                        )
                    ):
                        counts["dense_error"] = (
                            *counts["dense_query"],
                            tag[1].decode("ascii"),
                        )
                continue
            elif b"artifact publication admission deferred " in line:
                event = "publication_deferred"
            elif b"artifact publication rejected " in line:
                event = "publication_rejected"
            else:
                continue
            if event in _REPLAY_CAUSES:
                _, _, cause = line.rstrip().rpartition(b"=")
                if cause in _REPLAY_CAUSES[event]:
                    label = f"{event}_{cause.decode('ascii')}"
                    counts[label] = counts.get(label, 0) + 1
                    if event == "publication_rejected" and (
                        mode := re.search(
                            rb"artifact publication rejected mode=(publish|census|complete_streams|reconcile_units|append_chunks|prune_chunks|request_extraction) producer=",
                            line,
                        )
                    ):
                        label += "_" + mode[1].decode("ascii")
                        counts[label] = counts.get(label, 0) + 1
            counts[event] = counts.get(event, 0) + 1
    return counts


def test_replay_observation_limits_index_progress_to_the_live_handoff(tmp_path):
    log = tmp_path / "handoff.log"
    log.write_bytes(
        b"dense replay target advance deferred index=generated indexed=9 expected_docs=10\n"
    )
    cut = log.stat().st_size
    with log.open("ab") as out:
        for count in (224, 256):
            out.write(
                f"dense replay target advance deferred to artifact maintenance index=profiles indexed={count} expected_docs=300\n".encode()
            )
        out.write(
            b"dense replay target advance deferred by unavailable materialized coverage index=generated\n"
            b"antfly_stall_owner_progress id=3 group=42 generation=2 index=profiles applied=250 target=300 at_ns=17\n"
            b"antfly_stall_owner_progress id=4 group=42 generation=3 index=private applied=1 target=2 at_ns=18\n"
            b"storage-owner query failed operation=5 provider_error=IndexRebuilding hash=a87\n"
            b"local query failed operation=6 provider_error=Secret hash=b2 key=private\n"
            b"storage owner returned undeclared error err=OwnerUnavailable\n"
            b"storage owner returned undeclared error err=Secret key=private\n"
            b"internal group query failed group=42 err=Internal\n"
            b"internal group query failed group=42 err=Secret value=private\n"
            b"antfly_stall_dense query=3 group=42 phase=kernel_error at_ns=17 err=IndexRebuilding\n"
            b"antfly_stall_dense query=4 group=42 phase=error at_ns=18 err=Unexpected private detail\n"
            b"antfly_stall_dense query=5 group=42 phase=kernel_query at_ns=19\n"
            b"antfly_stall_dense query=6 group=42 phase=private at_ns=20\n"
            b"antfly_stall_graph barrier=7 group=42 phase=quorum at_ns=21\n"
            b"antfly_stall_graph barrier=8 group=42 phase=private at_ns=22\n"
            b"antfly_stall_visibility group=42 generation=2 cut=1 sequence=21 slices=20 at_ns=23\n"
            b"antfly_stall_leann ordinal=1 target=70 oldest=65 dirty=6 awaiting=4 applied=90 at_ns=24\n"
            b"antfly_stall_leann ordinal=2 target=72 oldest=66 dirty=7 awaiting=5 applied=91 at_ns=25 key=private\n"
        )
    assert _replay_observation(log, cut) == {
        "dense_pending": 3,
        "last_indexed": 256,
        "last_expected": 300,
        "profiles_first": (224, 300),
        "profiles_last": (256, 300),
        "profiles_pending": 2,
        "generated_unavailable": 1,
        "profiles_owner": (2, 250, 300, 17),
        "dense_query": (5, "kernel_query", 19),
        "dense_error": (3, "kernel_error", 17, "IndexRebuilding"),
        "provider_error": "IndexRebuilding",
        "storage_owner_error": "OwnerUnavailable",
        "group_query_error": "Internal",
        "graph_quorum": (7, 21),
        "visibility": (2, 1, 21, 20, 23),
        "leann": (1, 70, 65, 6, 4, 90, 24),
    }


def test_replay_observation_classifies_only_known_causes(tmp_path):
    path = tmp_path / "replica.log"
    path.write_bytes(
        b"data raft document apply deferred group_id=4 index=42 table=private attempts=1 suppressed_since_last_log=0 err=WriterLocked\n"
        b"artifact publication admission deferred group_id=4 error=NotLeader\n"
        b"artifact publication admission deferred group_id=4 error=private\n"
        b"artifact publication rejected mode=publish producer=private index=41 reason=stale_source\n"
        b"artifact publication rejected mode=publish producer=private index=43 reason=private\n"
    )
    assert _replay_observation(path) == {
        "apply_deferred": 1,
        "apply_deferred_WriterLocked": 1,
        "first_deferred_index": 42,
        "last_deferred_index": 42,
        "publication_deferred": 2,
        "publication_deferred_NotLeader": 1,
        "publication_rejected": 2,
        "publication_rejected_stale_source": 1,
        "publication_rejected_stale_source_publish": 1,
    }


def test_replay_observation_excludes_old_attempts_and_private_data(tmp_path):
    path = tmp_path / "node.log"
    path.write_bytes(b"warning: QuePaxa follower stopped group=old\n")
    offset = path.stat().st_size
    with path.open("ab") as log:
        for index in (21, 34):
            log.write(
                f"data raft document apply deferred group_id=7 index={index} table=private\n".encode()
            )
        log.write(
            b"dense replay target advance deferred index=private indexed=64 expected_docs=96\n"
        )
        log.write(
            b"public table query read failed table=private err=error.EnrichmentRetryInProgress\n"
        )
        log.write(
            b"antfly_stall_owner_open historical_apply=true phase=begin at_ns=1\n"
        )
        log.write(
            b"antfly_stall_owner_open historical_apply=false phase=begin at_ns=2\n"
        )
        log.write(b"antfly_stall_owner_close phase=begin at_ns=3\n")
        log.write(b"antfly_stall_point phase=owner_admission err=private\n")
        log.write(b"antfly_stall_point phase=private err=private\n")
        log.write(
            b"data raft owner retry table=private refresh=true contended=false same_group=true owner=private\n"
        )
        log.write(b"artifact publication rejected mode=private\n")
        log.write(b"warning: QuePaxa follower stopped group=4 err=private\xff\n")
        log.write(b"warning: failed err=ApplicationRecoveryRequired\n")
    assert _replay_observation(path, offset) == {
        "apply_deferred": 2,
        "first_deferred_index": 21,
        "last_deferred_index": 34,
        "historical_open": 1,
        "serving_open": 1,
        "owner_close": 1,
        "owner_admission": 1,
        "point_error": 1,
        "owner_retry": 1,
        "refresh": 1,
        "same_group": 1,
        "dense_pending": 1,
        "enrichment_pending": 1,
        "last_indexed": 64,
        "last_expected": 96,
        "publication_rejected": 1,
        "follower_stopped": 1,
        "recovery_required": 1,
    }


def _assert_local_rows_at(
    cluster,
    snapshot,
    urls,
    topology,
    documents,
    *,
    voters=None,
    consistency="stale",
    rosters=None,
    timeout_s=30,
    replay_logs=None,
):
    table_id, groups = topology
    assert snapshot is not None
    (physical_name,) = [
        item["name"] for item in snapshot["tables"] if item["table_id"] == table_id
    ]
    ranges = [item for item in snapshot["ranges"] if item["table_id"] == table_id]
    group_by_key = {}
    for key in documents:
        (group_by_key[key],) = [
            item["group_id"]
            for item in ranges
            if item["start_key"] <= key
            and (item["end_key"] is None or key < item["end_key"])
        ]
    assert set(group_by_key.values()) == groups

    with requests.Session() as session:
        for index, data_url in enumerate(urls):
            if voters is not None and index not in voters:
                continue
            log = replay_logs[data_url] if replay_logs else None
            start = log.stat().st_size if log else 0
            for key, expected in documents.items():
                group = group_by_key[key]
                if (
                    rosters is not None
                    and cluster.data_node_ids[index] not in rosters[group]
                ):
                    continue
                url = (
                    f"{data_url}/internal/v1/groups/{group}/tables/"
                    f"{quote(physical_name, safe='')}/documents/{quote(key, safe='')}"
                )

                # Report availability and content failures separately.
                # Keep row payloads out of recovery logs.
                observations = {}

                def row_matches(url=url, expected=expected, observations=observations):
                    try:
                        # Replaying a cold voter can outlast the 60-second
                        # service credential, including across earlier rows.
                        response = session.get(
                            url,
                            headers=internal_service_headers(),
                            params={"read_consistency": consistency},
                            timeout=5,
                        )
                        if expected is None:
                            if response.status_code == 404:
                                return True
                            reason = f"expected deletion, HTTP {response.status_code}"
                        elif response.status_code == 200:
                            row = response.json()
                            if isinstance(row, dict) and all(
                                row.get(field) == value
                                for field, value in expected.items()
                            ):
                                return True
                            reason = "content mismatch"
                        else:
                            reason = f"HTTP {response.status_code}"
                    except (requests.RequestException, ValueError) as exc:
                        reason = type(exc).__name__
                    observations[reason] = observations.get(reason, 0) + 1
                    return False

                if not wait_until(row_matches, timeout_s=timeout_s, interval_s=0.25):
                    pytest.fail(
                        f"group {group} row unavailable ({consistency}) at {data_url}, "
                        f"observations={observations}, replay={_replay_observation(log, start) if log else None}"
                    )


@pytest.mark.parametrize("three_by_three_backup_cluster", [True], indirect=True)
def test_three_by_three_explicitly_enables_online_merge(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_online_document_merge(three_by_three_backup_cluster)


@_replication_backends(
    automatic_split_bytes=64 * 1024 * 1024, automatic_merge_age_ms=20_000
)
def test_three_by_three_automatically_merges_undersized_shards(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    cluster = three_by_three_backup_cluster
    table = f"automatic_merge_{time.time_ns()}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 2})
        initial = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        )
        assert initial, cluster.debug_logs()
        table_id, initial_groups = initial
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
        receiver, donor = sorted(
            (
                shard
                for shard in snapshot["ranges"]
                if int(shard["group_id"]) in initial_groups
            ),
            key=lambda shard: shard["start_key"],
        )
        donor_key = donor["start_key"] + "preserved"
        donor_document = {"title": "document in the donor range"}
        _seed_cluster_docs_when_writable(
            cluster, session, table, {donor_key: donor_document}
        )
        merged = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=120,
        )
        assert merged, cluster.debug_logs()
        assert merged == (table_id, {int(receiver["group_id"])}), merged
        kept_key = donor["start_key"] + "after"
        kept_document = {"title": "write into the merged range"}
        _seed_cluster_docs_when_writable(
            cluster, session, table, {kept_key: kept_document}
        )
        for base in cluster.data_api_urls:
            for key, expected in {
                donor_key: donor_document,
                kept_key: kept_document,
            }.items():
                response = session.get(
                    f"{base}/tables/{table}/documents/{quote(key, safe='')}",
                    params={"consistency": "read_index"},
                    timeout=10,
                )
                assert _check_response(response)["title"] == expected["title"]


@_replication_backends(automatic_split_bytes=32 * 1024, protect_quepaxa_replica=True)
def test_three_by_three_automatically_splits_oversized_shard(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_cold_split_writes(
        three_by_three_backup_cluster, write_before_restart=True, verify_protection=True
    )


@_replication_backends(automatic_split_bytes=32 * 1024)
def test_oversized_split_accepts_first_cross_shard_write_after_cold_restart(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_cold_split_writes(
        three_by_three_backup_cluster, write_before_restart=False, cold_catalog=True
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(automatic_split_bytes=32 * 1024, data_voters=5)],
    indirect=True,
)
def test_five_voter_split_recovers_and_accepts_cross_shard_write(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_cold_split_writes(
        three_by_three_backup_cluster, write_before_restart=False
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            automatic_split_bytes=32 * 1024,
            data_voters=5,
            protect_quepaxa_replica=True,
            owner_volume=True,
        )
    ],
    indirect=True,
)
def test_encrypted_five_voter_split_recovers_on_cold_majorities(
    three_by_three_backup_cluster, secondary_index_recovery
):
    with secondary_index_recovery(three_by_three_backup_cluster):
        _exercise_cold_split_writes(
            three_by_three_backup_cluster,
            write_before_restart=False,
            cold_catalog=True,
            verify_protection=True,
            rotate_quorum=True,
        )


def _create_full_roster_table(
    cluster: ThreeByThreeBackupCluster,
    session: requests.Session,
    table: str,
    definition: dict,
    *,
    timeout_s: float = 30.0,
) -> None:
    if len(cluster.data_node_ids) == 3:
        _create_cluster_table_when_admitted(
            cluster, session, table, definition, timeout_s=timeout_s
        )
        return
    tablespace = f"five_{time.time_ns()}"
    api_url = cluster.data_api_urls[0]
    space = session.post(
        f"{api_url}/tablespaces/{tablespace}",
        json={
            "placement_policy_json": json.dumps(
                {"desired_replica_count": len(cluster.data_node_ids)}
            )
        },
        timeout=30,
    )
    assert space.status_code == 201, (space.status_code, space.text)
    _create_cluster_table_when_admitted(
        cluster,
        session,
        table,
        {**definition, "tablespace_name": tablespace},
        timeout_s=timeout_s,
    )


def _prepare_oversized_split(
    cluster: ThreeByThreeBackupCluster,
    session: requests.Session,
    table: str,
    *,
    restored: bool = False,
    rotate_quorum: bool = False,
    prefix: str = "doc",
) -> tuple[tuple[int, set[int]], dict]:
    if not restored:
        _create_full_roster_table(cluster, session, table, {"num_shards": 1})
    shard_count = 3 if restored else 1
    initial = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count),
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert initial is not None, cluster.debug_logs()

    rows = {
        f"{prefix}:{index:03d}": {
            "rank": index,
            "payload": hashlib.shake_256(str(index).encode()).hexdigest(1024),
        }
        for index in range(96)
    }
    if rotate_quorum:
        for row in rows.values():
            row["title"] = secrets.token_hex(24)
    _batch_cluster_docs_when_writable(cluster, session, table, inserts=rows)
    split = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count + 1),
        timeout_s=180.0,
        interval_s=0.5,
    )
    if split is None:
        snapshots = cluster.last_metadata_snapshots
        details = [
            {
                "split_transitions": snapshot.get("split_transitions", []),
                "merged_group_statuses": snapshot.get("merged_group_statuses", []),
            }
            for snapshot in snapshots
            if snapshot is not None
        ]
        pytest.fail(f"split did not publish: {details}\n{cluster.debug_logs()}")
    assert split[0] == initial[0] and initial[1] < split[1]
    return split, rows


def _exercise_cold_split_writes(
    cluster: ThreeByThreeBackupCluster,
    *,
    write_before_restart: bool,
    cold_catalog: bool = False,
    verify_protection: bool = False,
    rotate_quorum: bool = False,
    restored: bool = False,
) -> None:
    with requests.Session() as session:
        if restored:
            table, table_id = _three_by_three_cluster_backup_restore(
                cluster, session=session
            )
        else:
            table = f"size_split_{time.time_ns()}"
        split, rows = _prepare_oversized_split(
            cluster,
            session,
            table,
            restored=restored,
            rotate_quorum=rotate_quorum,
            prefix="8" if restored else "doc",
        )
        if restored:
            assert split[0] == table_id
            expected = {**_backup_source_docs(), **rows}
            for endpoint in cluster.data_api_urls:
                assert_workload_state(session, endpoint, table, table_id, rows=expected)
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
        ranges = {
            int(entry["group_id"]): entry
            for entry in snapshot["ranges"]
            if int(entry["table_id"]) == split[0]
        }
        assert set(ranges) == split[1]
        update_keys = []
        deletes = []
        for entry in ranges.values():
            shard_keys = [
                key
                for key in rows
                if key >= entry["start_key"]
                and (entry["end_key"] is None or key < entry["end_key"])
            ]
            if restored and not shard_keys:
                continue
            if restored:
                # Both split children must stay within the bounded middle shard.
                assert entry["start_key"] and entry["end_key"], entry
            assert len(shard_keys) >= 2, entry
            update_key, delete_key = shard_keys[:2]
            update_keys.append(update_key)
            deletes.append(delete_key)
        assert len(update_keys) == 2
        if restored:
            rows.update(_backup_source_docs())

        if write_before_restart:
            # Activate cross-shard admission while every voter is reachable
            # so this variant covers recovery of the durable protocol.
            before_restart = {
                key: {**rows[key], "updated_before_restart": True}
                for key in update_keys
            }
            _batch_cluster_docs_when_writable(
                cluster, session, table, inserts=before_restart
            )
            rows.update(before_restart)
        changes = {
            key: {**rows[key], "updated_after_restart": True} for key in update_keys
        }

        # Reopen both split ranges on a cold data majority. In the
        # first-write scenario, also reopen the catalog on a cold majority
        # whose original node is offline.
        data_count = len(cluster.data_node_ids)
        quorum = data_count // 2 + 1

        if rotate_quorum:
            terms = [rows[key]["title"] for key in update_keys + deletes]
            for row in changes.values():
                row["title"] = secrets.token_hex(24)
            terms.extend(row["title"] for row in changes.values())
            _assert_document_terms(
                cluster,
                session,
                table,
                range(data_count),
                terms,
                rows,
                equal_scores=True,
            )
        if cold_catalog:
            cluster.restart_cold_majority(metadata=True)
        store_ids = None

        def inspect_stopped():
            nonlocal store_ids
            if verify_protection and (cluster.backend == "quepaxa" or rotate_quorum):
                sentinels = [
                    rows[key]["payload"][:48].encode() for key in ("doc:000", "doc:095")
                ]
                if rotate_quorum:
                    sentinels.extend(term.encode() for term in terms)
                observed = _assert_table_protection(
                    cluster,
                    split[1],
                    sentinels + [base64.b64encode(value) for value in sentinels],
                    full_text=rotate_quorum,
                )
                if store_ids is None:
                    store_ids = observed
                else:
                    assert observed == store_ids

        cluster.restart_cold_majority(
            metadata=False, voters=tuple(range(quorum)), inspect_stopped=inspect_stopped
        )

        if cold_catalog:
            for voter in (1, 2):

                def recovered_catalog(voter=voter):
                    observed = cluster.metadata_snapshot(voter, request_timeout_s=5)
                    if observed is None:
                        return False
                    return {
                        int(entry["group_id"]): (entry["start_key"], entry["end_key"])
                        for entry in observed["ranges"]
                        if int(entry["table_id"]) == split[0]
                    } == {
                        group: (entry["start_key"], entry["end_key"])
                        for group, entry in ranges.items()
                    }

                assert wait_until(recovered_catalog, timeout_s=30), cluster.debug_logs()

        recovery_endpoints = cluster.data_api_urls[:quorum]

        def check_row(endpoint, key, expected):
            observed = None

            def row_matches(endpoint=endpoint, key=key, expected=expected):
                nonlocal observed
                try:
                    result = session.get(
                        f"{endpoint}/tables/{table}/documents/{key}",
                        params={"consistency": "read_index"},
                        timeout=5,
                    )
                except (requests.ConnectionError, requests.Timeout) as error:
                    observed = str(error)
                    return False
                observed = (result.status_code, result.text[:160])
                if result.status_code in (404, 503):
                    return result.status_code == 404 and expected is None
                result.raise_for_status()
                row = result.json()
                return expected is not None and all(
                    row.get(field) == value for field, value in expected.items()
                )

            assert wait_until(row_matches, timeout_s=30.0, interval_s=0.5), (
                f"split row {key!r} did not match at {endpoint}, "
                f"last observation {observed!r}\n{cluster.debug_logs()}"
            )

        for index, (key, expected) in enumerate(rows.items()):
            check_row(
                recovery_endpoints[index % len(recovery_endpoints)], key, expected
            )

        read_set = []
        if cold_catalog:
            for key in update_keys:
                observed = session.get(
                    f"{recovery_endpoints[0]}/tables/{table}/documents/{key}",
                    params={"consistency": "read_index"},
                    timeout=10,
                )
                assert observed.status_code == 200, observed.text
                version = observed.headers.get("X-Antfly-Version")
                assert version, observed.headers
                read_set.append({"table": table, "key": key, "version": version})

        # Update and delete one existing row in each range in a single
        # write-level batch while the minority remains offline.
        counts = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=changes,
            deletes=tuple(deletes),
            offline_data=tuple(range(quorum, data_count)),
            offline_metadata=0 if cold_catalog else None,
        )
        assert counts is not None, "post-split batch did not return an acknowledgement"
        assert counts["inserted"] == len(changes) and counts["deleted"] == len(deletes)
        if read_set:
            for key, expected in changes.items():
                check_row(recovery_endpoints[-1], key, expected)
            # Both recorded reads preceded the cross-range write. A later
            # transaction with these versions must leave both ranges intact.
            stale = session.post(
                f"{recovery_endpoints[-1]}/transactions/commit",
                json={
                    "sync_level": "write",
                    "read_set": read_set,
                    "tables": {
                        table: {
                            "inserts": {
                                key: {**row, "rank": -1} for key, row in changes.items()
                            }
                        }
                    },
                },
                timeout=30,
            )
            assert stale.status_code == 409, (stale.status_code, stale.text)
            outcome = stale.json()
            assert outcome["status"] == "aborted", outcome
            assert outcome["conflict"]["table"] == table, outcome
            assert outcome["conflict"]["key"] in update_keys, outcome

        for endpoint in recovery_endpoints:
            for key, expected in changes.items():
                check_row(endpoint, key, expected)
            for key in deletes:
                check_row(endpoint, key, None)

        if rotate_quorum:
            # Reopen both former laggards with just one member of the
            # committing quorum. No other up-to-date voter can serve reads.
            next_quorum = tuple(range(data_count - quorum, data_count))
            cluster.restart_cold_majority(
                metadata=False, voters=next_quorum, inspect_stopped=inspect_stopped
            )
            for voter in next_quorum:
                for key, expected in changes.items():
                    check_row(cluster.data_api_urls[voter], key, expected)
                for key in deletes:
                    check_row(cluster.data_api_urls[voter], key, None)
            # Routed reads alone could all hit the overlapping voter.
            _assert_local_rows_at(
                cluster,
                snapshot,
                cluster.data_urls,
                split,
                changes | dict.fromkeys(deletes),
                voters=next_quorum,
            )
            _assert_document_terms(cluster, session, table, next_quorum, terms, changes)
            for voter in next_quorum:
                cluster.data_procs[voter].kill()
            for voter in next_quorum:
                cluster.data_procs[voter].wait(timeout=10)
            inspect_stopped()


@both_replication_backends
def test_three_by_three_cluster_backup_restore_through_metadata_public_api(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, cold_restart_after_backup=True
    )


def _restore_fresh_tables(
    cluster,
    session,
    repository,
    *,
    request_key,
    before_wait=None,
    restore_mode="fail_if_exists",
):
    def admit_restore():
        for index, base in enumerate(cluster.metadata_public_urls):
            response = session.post(
                f"{base}/restore",
                json={**repository, "restore_mode": restore_mode},
                headers={"Idempotency-Key": request_key},
                timeout=5,
            )
            if _is_metadata_not_leader_response(response):
                continue
            assert response.status_code == 202, response.text
            return response.json()["job_id"], index
        return None

    admitted = wait_until(admit_restore, timeout_s=45, interval_s=0.25)
    assert admitted is not None, cluster.debug_logs()
    job_id, owner_index = admitted

    def read_job():
        for index, base in enumerate(cluster.metadata_public_urls):
            if cluster.metadata_procs[index].poll() is not None:
                continue
            try:
                response = session.get(f"{base}/restore/jobs/{job_id}", timeout=3)
            except requests.RequestException:
                continue
            if response.status_code in (404, 503):
                continue
            return _check_response(response)
        return None

    terminal = ("succeeded", "failed", "cancelled")
    if before_wait is not None:
        before_wait(read_job, terminal, owner_index)

    completed = wait_until(
        read_job,
        ready_when=lambda job: job is not None and job["phase"] in terminal,
        timeout_s=120,
        interval_s=0.25,
    )
    assert completed and completed["phase"] == "succeeded", (
        f"restore={completed!r}\n{cluster.debug_logs()}"
    )
    return completed


def _indexed_body_schema() -> dict:
    return {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {"body": {"type": "string"}},
                    "required": ["body"],
                    "additionalProperties": False,
                }
            }
        },
        "relational_indexes": [{"name": "by_body", "keys": [{"column": "body"}]}],
    }


def _indexed_body_with_payload_schema():
    schema = _indexed_body_schema()
    row_schema = schema["document_schemas"]["row"]["schema"]
    row_schema["properties"]["payload"] = {"type": "string"}
    row_schema["required"].append("payload")
    return schema


def _assert_indexed_relational_rows(
    cluster,
    session,
    table,
    schema_version,
    rows,
    *,
    fields=("body", "payload"),
    bounds=("indexed_", "indexed_z"),
    voters=None,
):
    for index, api_url in enumerate(cluster.data_api_urls):
        if voters is not None and index not in voters:
            continue

        def indexed_rows_match():
            try:
                response = session.post(
                    f"{api_url}/tables/{table}/rows/query",
                    json={
                        "schema_version": schema_version,
                        "index": "by_body",
                        "fields": list(fields),
                        "limit": 128,
                        "lower": {"values": [bounds[0]]},
                        "upper": {"values": [bounds[1]]},
                    },
                    timeout=5,
                )
            except requests.RequestException:
                return False
            if response.status_code in (404, 409, 503):
                return False
            response.raise_for_status()
            found = [json.loads(line) for line in response.text.splitlines()]
            return (
                len(found) == len(rows)
                and {item["_id"]: item["row"] for item in found} == rows
            )

        assert wait_until(indexed_rows_match, timeout_s=30, interval_s=0.5), (
            f"{table} index did not return all rows at {api_url}\n"
            f"{cluster.debug_logs()}"
        )


def _verify_cold_index_transition(cluster, session, table, version, topology, rows):
    count = len(cluster.data_procs)
    first = (0, 1) if cluster.backend == "raft" and count == 3 else (0, 1, 2)
    assert count in (3, 5)
    laggards = tuple(range(len(first), count))
    keys = (min(rows), max(rows))
    changes = {
        key: {
            "body": "indexed_" + secrets.token_hex(24),
            "payload": "replacement_" + secrets.token_hex(24),
        }
        for key in keys
    }
    successors = (
        {
            f"{key}:next": {
                "body": "indexed_" + secrets.token_hex(24),
                "payload": "successor_" + secrets.token_hex(24),
            }
            for key in keys
        }
        if laggards
        else {}
    )
    markers = []
    for sample in (
        rows if len(rows) <= 4 else {key: rows[key] for key in keys},
        changes,
        successors,
    ):
        for row in sample.values():
            markers.extend(_retained_row_markers(row, prefix_length=48))

    stores = None

    def audit():
        nonlocal stores
        observed = _assert_table_protection(cluster, topology[1], markers)
        if stores is None:
            stores = observed
        else:
            assert observed == stores

    cluster.assert_processes_alive()
    cluster.restart_cold_majority(metadata=False, voters=first, inspect_stopped=audit)
    _assert_indexed_relational_rows(
        cluster, session, table, version, rows, voters=first
    )

    if laggards:
        # Replace indexed keys in both ranges and reopen just one voter
        # from the committing quorum alongside every lagging voter.
        _batch_cluster_docs_when_writable(
            cluster, session, table, inserts=changes, offline_data=laggards
        )
        expected = rows | changes
        _assert_indexed_relational_rows(
            cluster, session, table, version, expected, voters=first
        )
        second = (first[-1], *laggards)
        cluster.restart_cold_majority(
            metadata=False, voters=second, inspect_stopped=audit
        )
        _assert_indexed_relational_rows(
            cluster, session, table, version, expected, voters=second
        )
        _assert_group_local_rows(cluster, topology, changes, voters=second)

        # Retire both rewritten index keys on the second majority. Only
        # a former laggard carries that decision into the third majority.
        counts = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=successors,
            deletes=keys,
            offline_data=first[:-1],
        )
        assert counts and counts["deleted"] == counts["inserted"] == len(keys)
        remaining = {k: v for k, v in rows.items() if k not in changes} | successors
        local = successors | dict.fromkeys(keys)

        def verify_retirement(voters):
            # Confirm live rows on each group before interpreting a local
            # 404 as evidence of deletion. Routed reads may hit one peer.
            _assert_group_local_rows(cluster, topology, local, voters=voters)
            _assert_indexed_relational_rows(
                cluster, session, table, version, remaining, voters=voters
            )

        verify_retirement(second)
        for voters in ((*first[:-1], laggards[0]), tuple(range(count))):
            cluster.restart_cold_majority(
                metadata=False, voters=voters, inspect_stopped=audit
            )
            verify_retirement(voters)

    cluster.assert_processes_alive()
    for process in cluster.data_procs:
        if process.poll() is None:
            process.kill()
    for process in cluster.data_procs:
        process.wait(timeout=10)
    audit()


_raft_roster_applied = partial(stable_voter_reports, backend="raft")


def _rotate_transfer_ring(work, transfer):
    """Publish a dual-read ring for live donors and a successor-only ring for recipients."""
    ring = json.loads(transfer.read_text())
    replacement = {"id": "next-transfer", "key": secrets.token_hex(32)}
    assert all(key["id"] != replacement["id"] for key in ring["keys"])
    ring["keys"].append(replacement)
    ring["active"] = replacement["id"]

    def publish(path, contents):
        staged = path.with_suffix(".pending")
        staged.touch(mode=0o600, exist_ok=False)
        staged.write_text(json.dumps(contents))
        staged.replace(path)

    recipient = work / "recipient-transfer.json"
    publish(recipient, {"active": replacement["id"], "keys": [replacement]})
    publish(transfer, ring)
    return recipient


@e2e_resource("antfly_process")
@pytest.mark.parametrize("outage", [False, True], ids=["drain", "outage"])
@pytest.mark.parametrize("shards", [1, 2])
def test_encrypted_raft_replacement_voter(request, monkeypatch, outage, shards):
    _exercise_raft_replacement(request, monkeypatch, outage, shards)


@e2e_resource("antfly_process")
@pytest.mark.parametrize("chunked", [False, True], ids=["generated", "chunked"])
@pytest.mark.parametrize("outage", [False, True], ids=["drain", "outage"])
def test_encrypted_raft_generated_replacement(
    request, monkeypatch, rate_limited_openai_embedder, outage, chunked
):
    provider = rate_limited_openai_embedder
    provider.allow_all_requests()
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    _exercise_raft_replacement(
        request, monkeypatch, outage, 1, provider=provider, chunked=chunked
    )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize("kind", ["generated", "chunked"])
@pytest.mark.parametrize("outage", [False, True], ids=["drain", "outage"])
def test_encrypted_quepaxa_generated_replacement(
    request, monkeypatch, rate_limited_openai_embedder, kind, outage
):
    _run_vector_replacement(
        request, monkeypatch, rate_limited_openai_embedder, "quepaxa", kind, outage
    )


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend,kind",
    [
        pytest.param(
            backend,
            kind,
            marks=pytest.mark.skipif(
                backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        )
        for backend in ("raft", "quepaxa")
        for kind in (
            "generated",
            "chunked",
            "leann",
            "mixed",
            "mixed-buffer",
            "mixed-cold",
        )
        if backend == "quepaxa" or kind != "mixed-cold"
    ],
)
def test_encrypted_vector_lost_volume(
    request, monkeypatch, rate_limited_openai_embedder, backend, kind
):
    _run_vector_replacement(
        request,
        monkeypatch,
        rate_limited_openai_embedder,
        backend,
        kind,
        outage=True,
        lose_volume=True,
    )


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend,kind",
    [
        pytest.param(
            backend,
            kind,
            id=backend if kind == "chunked" else f"{backend}-{kind}",
            marks=pytest.mark.skipif(
                backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
            ),
        )
        for backend in ("raft", "quepaxa")
        for kind in ("chunked", "mixed")
    ],
)
def test_encrypted_chained_replacement(
    request, monkeypatch, rate_limited_openai_embedder, backend, kind
):
    """Interrupt the second replacement and cold-open both index generations."""
    _run_vector_replacement(
        request,
        monkeypatch,
        rate_limited_openai_embedder,
        backend,
        kind=kind,
        outage=False,
        chained=True,
    )


def _run_vector_replacement(
    request,
    monkeypatch,
    provider,
    backend,
    kind,
    outage,
    *,
    lose_volume=False,
    chained=False,
):
    from encrypted_volumes import encrypted_image

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    provider.allow_all_requests()
    monkeypatch.setenv("OPENAI_API_KEY", "local-embedding-fixture")
    for role in ("PRIMARY", "DATA", "WAL", "METADATA", "DATA_SNAPSHOT"):
        monkeypatch.delenv(f"ANTFLY_{backend.upper()}_{role}_KEYRING", raising=False)
    with encrypted_image(f"{backend}-vectors") as work, ExitStack() as mounts:
        disks = {}
        volumes = [None] * (5 if chained else 4)
        if chained and backend == "quepaxa":
            _quepaxa_session_keys(monkeypatch, work)
        if lose_volume:
            from test_encrypted_volume_recovery import keyring

            # Independent role IDs make the live key set observable after
            # replacing the primary without retiring the WAL or apply key.
            for role in ("DATA", "WAL", "DATA_SNAPSHOT", "METADATA"):
                monkeypatch.setenv(
                    f"ANTFLY_{backend.upper()}_{role}_KEYRING",
                    str(keyring(work / f"{role}.json", role.lower())),
                )
            # Any three of four voters include at least one of the last two.
            # Isolate both before placement so the failed voter can disappear
            # without taking a survivor or the replacement with it.
            devices = {work.stat().st_dev}
            for node in (6, 7):
                disk = mounts.enter_context(ExitStack())
                home = disk.enter_context(encrypted_image(f"vector-voter-{node}"))
                assert home.is_mount() and home.stat().st_dev not in devices
                devices.add(home.stat().st_dev)
                disks[node] = disk
                volumes[node - 4] = home
        monkeypatch.setenv("TMPDIR", str(work))
        cluster = ThreeByThreeBackupCluster(
            binary,
            backend=backend,
            data_volumes=tuple(volumes),
            root_parent=work,
            protect_primary=True,
            protect_quepaxa_replica=backend == "quepaxa",
            protect_raft_transfer=backend == "raft",
            protect_raft_wal=backend == "raft",
            data_voters=len(volumes),
            repair_placements=True,
            repair_failed_stores=outage,
            auth_enabled=True,
        )
        try:
            with requests.Session() as session:
                session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
                cut = _replace_vector_voter(
                    cluster,
                    session,
                    provider,
                    kind,
                    outage,
                    disks,
                    chained=chained,
                )
            if backend == "quepaxa":
                for path in cluster.data_log_paths:
                    replay = _replay_observation(path)
                    assert not replay.get("follower_stopped"), replay
                    assert not replay.get("recovery_required"), replay
        finally:
            cluster.stop()
        assert provider.stats() == cut
    record_volume_evidence(request)


def _restart_pending_handoff(
    cluster, group, epoch, spare, url, offline, current, leaving, roots, application
):
    """Keep the incoming voter offline while the catalog recovers its reservation."""
    query = {"group": group, "predecessor_epoch": epoch}

    def raft_pending():
        reports = {}
        for index in range(len(cluster.metadata_admin_urls)):
            response = cluster.metadata_snapshot_response(index, request_timeout_s=5)
            if response.status_code == 503:
                return None
            snapshot = _check_response(response)
            placements = [
                i
                for i in snapshot["placement_intents"]
                if int(i["record"]["group_id"]) == group
            ]
            if not any(int(i["record"]["local_node_id"]) == spare for i in placements):
                return None
            assert not _raft_roster_applied(
                snapshot, {group: current - {leaving} | {spare}}
            )
            reports[str(index + 1)] = snapshot
        return raft_bootstrap_placement(
            reports,
            [1, 2, 3],
            cluster=cluster.catalog_incarnation,
            group=group,
            predecessor=current,
            successor=current - {leaving} | {spare},
        )

    def quepaxa_pending():
        records = {}
        for node, voter in enumerate(cluster.metadata_admin_urls, 1):
            record = records[str(node)] = {}
            for name, operation, fields in (
                ("plan", "quepaxa_successor_plan", query),
                ("ready", "quepaxa_successor_ready_cut", query),
                ("active", "quepaxa_successor_ready_cut", dict(query, active=True)),
            ):
                response = cluster._admin_catalog(voter, {operation: fields})
                if response.status_code == 503:
                    return None
                response.raise_for_status()
                record[name] = response.json()
                if name == "plan" and record[name] is None:
                    return None
        digest = reconcile_pending(
            records,
            [1, 2, 3],
            incarnation=cluster.catalog_incarnation,
            shard=QuePaxaShard(group, application, epoch),
            predecessor={n: roots[n] for n in current},
            successor={n: roots[n] for n in current - {leaving} | {spare}},
        )
        status = requests.get(url, headers=internal_service_headers(), timeout=5)
        if status.status_code == 503:
            return None
        assert _check_response(status)["safe_to_terminate"] is False
        return digest

    pending = quepaxa_pending if cluster.backend == "quepaxa" else raft_pending
    admitted = wait_until(pending, timeout_s=45)
    assert admitted, cluster.debug_logs()
    for proc in cluster.metadata_procs:
        proc.kill()
    for proc in cluster.metadata_procs:
        proc.wait(timeout=10)
    cluster.restart_crashed_nodes(metadata=True, indices=range(3))
    assert wait_until(pending, timeout_s=45) == admitted, cluster.debug_logs()
    cluster.restart_crashed_nodes(metadata=False, indices=[n - 4 for n in offline])
    return admitted


def _membership_observation(snapshots, group, voters):
    """Keep endpoint and voter gaps distinct without logging application data."""
    fields = (
        "local_voter",
        "voter_set_known",
        "voter_count",
        "joint_consensus",
        "transition_pending",
        "relocation_generation",
        "local_leader",
        "raft_term",
        "raft_membership_index",
        "raft_applied_index",
    )
    observations = []
    for snapshot in snapshots:
        if not snapshot:
            observations.append("unavailable")
            continue
        reports = {node: [] for node in sorted(voters)}
        for store in snapshot.get("stores", []):
            node = store.get("store_id")
            if node not in reports:
                continue
            for row in store.get("group_statuses", []):
                if row.get("group_id") == group:
                    reports[node].append(
                        {
                            key: row[key]
                            for key in fields
                            if type(row.get(key)) in (int, bool)
                        }
                    )
        observations.append(reports)
    return observations


def test_membership_observation_keeps_endpoint_and_voter_gaps_separate():
    report = {
        "group_id": 17,
        "local_voter": True,
        "raft_applied_index": 23,
        "payload": "private",
        "voter_count": "malformed",
    }
    snapshot = {
        "stores": [
            {"store_id": 4, "group_statuses": [report, {"group_id": 18}]},
            {"store_id": 6, "group_statuses": [report]},
        ]
    }
    assert _membership_observation([snapshot, None], 17, {4, 5}) == [
        {4: [{"local_voter": True, "raft_applied_index": 23}], 5: []},
        "unavailable",
    ]


@pytest.mark.parametrize(
    ("failure", "expected_error"),
    [(503, None), ("timeout", None), (401, AssertionError), ("malformed", ValueError)],
)
def test_membership_snapshot_needs_no_public_gateway(failure, expected_error):
    from types import SimpleNamespace

    def read(index, *, request_timeout_s):
        assert request_timeout_s == 5
        if index and failure == "timeout":
            raise requests.ReadTimeout()
        response = requests.Response()
        response.status_code = failure if index and isinstance(failure, int) else 200
        response._content = (
            b"{" if index and failure == "malformed" else b'{"stores":[]}'
        )
        return response

    with ThreadPoolExecutor(max_workers=2) as executor:
        cluster = SimpleNamespace(
            metadata_admin_urls=["first", "second"],
            _metadata_probe_executor=executor,
            metadata_snapshot_response=read,
        )
        sample = partial(
            ThreeByThreeBackupCluster.metadata_snapshots,
            cluster,
            request_timeout_s=5,
            annotate_names=False,
        )
        if expected_error:
            with pytest.raises(expected_error):
                sample()
            return
        observed = sample()
        assert observed == [{"stores": []}, None]
        assert cluster.last_metadata_snapshots == observed
        assert cluster.last_metadata_snapshot_observations[1]["error"]


def _replace_vector_voter(cluster, session, provider, kind, outage, disks, *, chained):
    mixed = kind in ("mixed", "mixed-buffer", "mixed-cold")
    assert mixed or kind in ("generated", "leann", "chunked")
    chunked = kind == "chunked"
    generated = kind != "leann"
    leann = mixed or kind == "leann"
    if cluster.backend == "quepaxa":
        cluster._enroll_store_roots()
    table = f"vectors_{time.time_ns()}"
    definition = {"num_shards": 1}
    if leann:
        from test_index_lifecycle import (
            _leann_doc,
            _leann_index_definition,
            _leann_vector,
        )

        definition["indexes"] = {"profiles": _leann_index_definition()}
        if generated:
            # The catalog materializes this default for generated vectors.
            # Request it explicitly so an uncertain create can be matched exactly.
            definition["indexes"]["generated"] = {
                **_generated_index_definition(provider, chunked=False),
                "publication_policy": "progressive",
            }
    _create_cluster_table_when_admitted(cluster, session, table, definition)
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(
            table, shard_count=1, replica_count=3
        ),
        timeout_s=90,
    )
    assert topology, cluster.debug_logs()
    (group,) = topology[1]

    def roster(snapshot):
        return {
            int(intent["record"]["local_node_id"])
            for intent in snapshot["placement_intents"]
            if int(intent["record"]["group_id"]) == group
        }

    original = roster(cluster.last_metadata_snapshots[0])
    spares = set(cluster.data_node_ids) - original
    assert len(spares) == (2 if chained else 1)
    incoming = min(spares)
    outgoing = max(original)
    successors = original - {outgoing} | {incoming}
    writer = cluster.data_api_urls[incoming - 4]
    if generated and not leann:
        _create_generated_index(session, writer, table, provider, chunked=chunked)
    keys = (secrets.token_hex(24), secrets.token_hex(24))
    docs = {
        key: {"content": (word + " body ") * 5 + word + " tail"}
        for key, word in zip(keys, ("alpha", "beta"), strict=True)
    }
    graph = bool((disks or chained) and chunked)
    if graph:
        # Track the original postings, a majority-only insert and two
        # replacements independently of vector ranking and graph traversal.
        terms = [secrets.token_hex(24) for _ in range(5)]
        for key, term in zip(keys, terms[:2], strict=True):
            docs[key]["title"] = term
        _create_graph_index(session, writer, table, with_field=True)
        docs[keys[0]]["parent_id"] = keys[1]
    probes = (
        [
            ("generated", [1.0, 0.0, 0.0], keys[0]),
            ("generated", [0.0, 1.0, 0.0], keys[1]),
        ]
        if generated
        else []
    )
    profile_probes = []
    profile_rows = {}
    retired_profiles = set()
    if leann:
        if not generated:
            provider.deny_requests()
        # Exercise both LEANN's exact buffer and its persisted graph.
        profile_count = 32 if kind == "mixed-buffer" else 300
        profile_keys = [secrets.token_hex(24) for _ in range(profile_count)]
        batch_size = 32 if generated else len(profile_keys)
        for offset in range(0, len(profile_keys), batch_size):
            page = profile_keys[offset : offset + batch_size]
            result = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts={
                    key: _leann_doc("profiles", i)
                    for i, key in enumerate(page, start=offset)
                },
                sync_level="full_index",
                timeout_s=60,
            )
            assert result is not None and result["inserted"] == len(page)
            if generated:
                _check_vector_probes(
                    cluster,
                    session,
                    table,
                    [("profiles", _leann_vector(offset), page[0])],
                    apis=[writer],
                    timeout_s=120,
                    loaded_profiles=offset + len(page)
                    if cluster.backend == "quepaxa"
                    else None,
                )
        profile_probes = [
            ("profiles", _leann_vector(i), profile_keys[i])
            for i in (7, len(profile_keys) - 1)
        ]

        for i in (7, len(profile_keys) - 1):
            profile_rows[profile_keys[i]] = {"body": _leann_doc("profiles", i)["body"]}

    replay_offsets = {}

    def check(voters, expected, *, initial=False):
        apis = [cluster.data_api_urls[n - 4] for n in voters]
        _assert_local_rows_at(
            cluster,
            cluster.last_metadata_snapshots[0],
            [cluster.data_urls[n - 4] for n in voters],
            topology,
            expected | profile_rows,
            replay_logs=dict(
                zip(cluster.data_urls, cluster.data_log_paths, strict=True)
            ),
            # Cold replicas replay both projection streams before local reads.
            timeout_s=120 if mixed and cluster.backend == "quepaxa" else 30,
        )
        # The mixed fixture must settle both projections over the initial
        # load. Subsequent checks keep the normal recovery budget.
        _check_vector_probes(
            cluster,
            session,
            table,
            probes + profile_probes,
            apis=apis,
            retired_sources=retired_profiles,
            timeout_s=180 if initial and mixed else 45,
            replay_offsets=replay_offsets,
        )
        if mixed:
            # The deleted profile had no content and therefore no generated
            # artifact. Its skip must still leave the active generation.
            total = len(profile_keys) + len(expected)
            produced = sum("content" in row for row in expected.values())
            for api in apis:
                coverage = _check_response(
                    session.get(f"{api}/tables/{table}/indexes/generated", timeout=10)
                )["status"]["coverage"]
                assert coverage["source_total"] == coverage["covered"] == total, (
                    coverage
                )
                assert coverage["produced"] == produced, coverage
                assert coverage["skipped"] == total - produced, coverage
                assert coverage["healthy"] is True, coverage
        if leann:
            for node in voters:
                _wait_for_active_leann(cluster, group, node, "profiles")
        if graph:
            _assert_document_terms(
                cluster, session, table, [n - 4 for n in voters], terms, expected
            )
            target = expected[keys[0]]["parent_id"]
            previous = () if target == keys[1] else (keys[1],)
            _check_graph_edge(
                session,
                cluster,
                apis,
                table,
                GraphEdge(keys[0], target, previous),
                edge_type="parent",
            )
        if chunked:
            return _generated_chunks(session, apis, table, keys, docs)

    _batch_cluster_docs_when_writable(cluster, session, table, inserts=docs)
    chunks = check(original, docs, initial=True)
    provider.deny_requests()
    cut = provider.stats()
    assert (cut["successful_requests"] > 0) == generated
    ring = Path(
        cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
    )
    markers = _retained_row_markers(dict(enumerate(keys)))
    for row in docs.values():
        markers.extend(_retained_row_markers(row))

    if leann:
        for _, vector, key in profile_probes:
            markers.extend(embedded_markers(key.encode()))
            markers.extend(embedded_markers(struct.pack("<8f", *vector)))

    def audit(node):
        replica = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
        identity = (replica / "root_identity.checkpoint").read_bytes()
        primary, owner = _table_directory_stores(
            replica, group, identity, cluster.backend
        )[0]
        if graph:
            node_ring = cluster.voter_primary_keyrings.get(node, ring)
            verify_graph_files(cluster.cli_binary, primary, owner, node_ring)
            verify_text_segments(cluster.cli_binary, primary, owner, node_ring)
        if leann:
            verify_leann_files(
                cluster.cli_binary,
                primary,
                owner,
                cluster.voter_primary_keyrings.get(node, ring),
                "profiles",
                replicated=cluster.backend == "quepaxa",
            )
        assert_voter_no_cleartext(replica.parent, node, markers)
        if not generated:
            return []
        return verify_dense_postings(
            cluster.cli_binary,
            primary,
            owner,
            cluster.voter_primary_keyrings.get(node, ring),
            "generated",
        )

    def replace_profile(api, offline=()):
        # Replace the same vector under a fresh identity. A stale graph can
        # still rank the new winner first while retaining the deleted runner-up.
        previous = profile_keys[7]
        winner = secrets.token_hex(24)
        row = _leann_doc("profiles", 7)
        result = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={winner: row},
            deletes=(previous,),
            api_url=api,
            offline_data=offline,
            sync_level="full_index",
            timeout_s=60,
        )
        assert result is not None and result["inserted"] == 1
        profile_keys[7] = winner
        profile_rows[previous] = None
        profile_rows[winner] = {"body": row["body"]}
        retired_profiles.add(previous)
        profile_probes[0] = ("profiles", _leann_vector(7), winner)
        markers.extend(embedded_markers(winner.encode()))

    if chained:
        (catalog_id,) = {
            s["status"]["metadata_incarnation"] for s in cluster.last_metadata_snapshots
        }
        assert catalog_id == cluster.catalog_incarnation
        quepaxa = cluster.backend == "quepaxa"
        roots = cluster._replacement_roots(cluster.data_node_ids)
        current = original
        retained = []
        histories = []
        saved_archives = {}
        remaining = set(spares)
        expected = dict(docs)

        def serving_placement(members):
            snapshots = cluster.metadata_snapshots()
            if len(snapshots) != 3 or not all(
                s and roster(s) == members for s in snapshots
            ):
                return None
            catalog = {str(group): {"voters": sorted(map(str, members)), "quorum": 2}}
            try:
                return stable_catalog_placements(
                    catalog_id, catalog, snapshots, backend=cluster.backend
                )
            except VoterReportsPending:
                return None

        for epoch in (1, 2):
            replay_offsets = {
                path: path.stat().st_size for path in cluster.data_log_paths
            }
            leaving = max(current & original)
            coordinator = (
                1 if quepaxa else cluster.metadata_stable_leader_id(timeout_s=30)
            )
            assert coordinator, cluster.debug_logs()
            url = f"{cluster.metadata_admin_urls[coordinator - 1]}/internal/v1/nodes/{leaving}/shutdown"
            interrupt = epoch == 2
            if interrupt:
                (spare,) = remaining
                offline = {spare}
                if quepaxa:
                    # Leave two predecessor voters online, but only one
                    # successor. A single missing successor still permits
                    # a quorum of readiness receipts.
                    offline.add(min(current - {leaving}))
                for node in offline:
                    process = cluster.data_procs[node - 4]
                    process.kill()
                    process.wait(timeout=10)
            response = requests.put(
                url,
                headers=internal_service_headers(),
                json={"type": "remove", "reason": "e2e"},
                timeout=10,
            )
            assert response.status_code == 202, response.text

            if interrupt:
                reserved = _restart_pending_handoff(
                    cluster,
                    group,
                    epoch,
                    spare,
                    url,
                    offline,
                    current,
                    leaving,
                    roots,
                    retained[0]["shard"].application if quepaxa else None,
                )

            def activated():
                snapshots = cluster.metadata_snapshots()
                if not snapshots or not all(snapshots):
                    return None
                members = roster(snapshots[0])
                if not all(roster(s) == members for s in snapshots):
                    return None
                if not any(members == current - {leaving} | {n} for n in remaining):
                    return None
                if not all(
                    stable_voter_reports(s, {group: members}, backend=cluster.backend)
                    for s in snapshots
                ):
                    return None
                if not quepaxa:
                    return members
                if not all(
                    (
                        cluster._data_volume(n)
                        / f"data-{n}-replicas"
                        / f"quepaxa-data-admitted-{group}-epoch-{epoch + 1}"
                    ).is_file()
                    for n in members
                ):
                    return None
                status = requests.get(
                    url, headers=internal_service_headers(), timeout=5
                )
                if (
                    status.status_code == 503
                    or not _check_response(status)["safe_to_terminate"]
                ):
                    return None
                return members

            members = wait_until(activated, timeout_s=90)
            assert members, cluster.debug_logs()
            # Pin each serving roster before using its incoming voter. Cold
            # recovery must retain the last admitted generations on both engines.
            admitted_placement = wait_until(
                lambda: serving_placement(members), timeout_s=60
            )
            assert admitted_placement, cluster.debug_logs()
            if interrupt and not quepaxa:
                assert admitted_placement["generations"][str(group)] == {
                    str(n): reserved[n] for n in members
                }
            (added,) = members - current
            remaining.remove(added)
            if quepaxa:
                retained.append(
                    cluster._activation_handoff(group, current, members, roots, epoch)
                )
                cuts = reconcile_activation_chain(
                    retained, [1, 2, 3], incarnation=cluster.catalog_incarnation
                )
                ready = cuts[-1]
                if interrupt:
                    assert bytes(ready["plan_digest"]) == reserved
                pins = wait_until(
                    partial(_pin_quepaxa_archives, cluster, current, ready),
                    timeout_s=15,
                )
                assert pins, cluster.debug_logs()
                if epoch == 1:
                    saved_archives[epoch] = _retain_quepaxa_archives(cluster, pins)
                histories.append((current, ready, pins))
            current = members
            assert check(current, expected) == chunks
            assert provider.stats() == cut
            # Each incoming voter serves a mutation without new inference.
            # The first must survive the interrupted handoff and the second
            # must survive a cold start with both former voters unavailable.
            api = cluster.data_api_urls[added - 4]
            if leann:
                replace_profile(api)
            else:
                extra = {secrets.token_hex(24): {"title": terms[epoch + 1]}}
                _batch_cluster_docs_when_writable(
                    cluster,
                    session,
                    table,
                    inserts=extra,
                    api_url=api,
                    timeout_s=60,
                )
                expected.update(extra)
                markers.extend(_retained_row_markers(next(iter(extra.values()))))
            assert check(current, expected) == chunks
            assert provider.stats() == cut

        assert current >= spares and not remaining
        for proc in [*cluster.data_procs, *cluster.metadata_procs]:
            proc.kill()
            proc.wait(timeout=10)
        for node in current:
            audit(node)
        # Retired roots can keep older graphs, transfer payloads and partial
        # staging files even when they no longer have a serving table.
        for node in original - current:
            assert_voter_no_cleartext(cluster.data_volumes[node - 4], node, markers)
        if quepaxa:
            _audit_quepaxa_archives(
                cluster,
                histories,
                cluster.process_env["ANTFLY_QUEPAXA_WAL_KEYRING"],
                retained=saved_archives,
            )
        _assert_table_protection(
            cluster,
            {group},
            markers,
            selected_nodes=current,
            quepaxa_epoch=3,
        )
        # Rebuild the serving assignment from cold catalog replicas.
        # Neither retired voter may supply an owner read or a replay.
        cluster.restart_crashed_nodes(metadata=True, indices=range(3))
        cluster.restart_crashed_nodes(metadata=False, indices=[n - 4 for n in current])
        assert check(current, expected) == chunks
        assert provider.stats() == cut
        assert cluster._replacement_roots(current) == {n: roots[n] for n in current}

        recovered = wait_until(lambda: serving_placement(current), timeout_s=60)
        assert recovered == admitted_placement, cluster.debug_logs()
        if quepaxa:
            # Read both decisions again. Reuse only the preflight identities
            # for the archived assignment whose serving cursor is now retired.
            earlier = dict(retained[0], records=cluster._activation_records(group, 1))
            latest = cluster._activation_handoff(
                group, set(retained[-1]["predecessor"]), current, roots, 2
            )
            assert (
                reconcile_activation_chain(
                    [earlier, latest],
                    [1, 2, 3],
                    incarnation=cluster.catalog_incarnation,
                )
                == cuts
            )
        return cut

    def rotate(node, voters, expected):
        proc = cluster.data_procs[node - 4]
        proc.kill()
        proc.wait(timeout=10)
        online = sorted(voters - {node})
        _assert_local_rows_at(
            cluster,
            cluster.last_metadata_snapshots[0],
            [cluster.data_urls[n - 4] for n in online],
            topology,
            expected,
            consistency="read_index",
        )
        assert node not in cluster.voter_primary_keyrings
        rotated[node] = _rewrap_replacement_primary(
            cluster, group, node, ring, successor
        )
        cluster.voter_primary_keyrings[node] = successor
        cluster.restart_crashed_node(metadata=False, index=node - 4)

    raft_ids = (
        {
            Path(cluster.process_env[f"ANTFLY_RAFT_{role}_KEYRING"]): key
            for role, key in (("PRIMARY", "test"), ("DATA", "data"), ("WAL", "wal"))
        }
        if disks and cluster.backend == "raft"
        else {}
    )
    if disks:
        from test_encrypted_volume_recovery import keyring

        successor = keyring(cluster.root / "replacement-primary.json", "replacement")
        rotated = {}
        if chunked:
            # Start the rollout before losing the old voter. The survivor
            # must serve and transfer state without the old primary key.
            rotate(min(original), original, docs)
            assert check(original, docs) == chunks
            assert provider.stats() == cut
            assert all(
                s and roster(s) == original for s in cluster.metadata_snapshots()
            )
        # Establish a recoverable inventory before simulating permanent
        # loss. The fixture may have just appended to a fresh vector WAL.
        _reopen_before_volume_loss(cluster, outgoing)
        assert check(original, docs) == chunks
        assert provider.stats() == cut
    if cluster.backend == "quepaxa":
        roots = cluster._replacement_roots(original | successors)
    coordinator = (
        1
        if cluster.backend == "quepaxa"
        else cluster.metadata_stable_leader_id(timeout_s=30)
    )
    assert coordinator
    url = f"{cluster.metadata_admin_urls[coordinator - 1]}/internal/v1/nodes/{outgoing}/shutdown"
    if outage:
        lost = cluster.data_procs[outgoing - 4]
        lost.kill()
        lost.wait(timeout=10)
        if disks:
            # Catch-up after the initial replay can append to a WAL that
            # already has a committed prefix. Fence those appends through
            # the writer before pinning the exact extent of the lost disk.
            audit(outgoing)
            for _ in range(3):
                cluster.restart_crashed_nodes(metadata=False, indices=[outgoing - 4])
                assert check(original, docs) == chunks
                assert provider.stats() == cut
                lost = cluster.data_procs[outgoing - 4]
                lost.kill()
                lost.wait(timeout=10)
                pending = audit(outgoing)
                if not pending:
                    break
            assert not pending, pending
            directories = []
            stores = _assert_table_protection(
                cluster,
                topology[1],
                markers,
                selected_nodes=(outgoing,),
                inventory=directories,
                raft_key_ids=raft_ids,
            )
            lost_scope, retained_primary = _lose_voter_volume(
                cluster,
                outgoing,
                disks[outgoing],
                stores,
                directories,
                graph=graph,
                leann=leann,
                generated=generated,
                retain_mixed=kind == "mixed-buffer",
            )
    if not outage or cluster.backend == "raft":
        response = requests.put(
            url,
            headers=internal_service_headers(),
            json={"type": "remove", "reason": "e2e"},
            timeout=10,
        )
        assert response.status_code == 202, response.text

    def admitted():
        cluster.assert_processes_alive(offline_data=(outgoing - 4,) if outage else ())
        # Use the same allowance as the rolling placement audit for a
        # linearizable catalog read during checkpoint replay.
        snapshots = cluster.metadata_snapshots(
            request_timeout_s=5, annotate_names=False
        )
        if not all(s and roster(s) == successors for s in snapshots):
            return False
        if cluster.backend == "raft":
            return all(_raft_roster_applied(s, {group: successors}) for s in snapshots)
        if mixed and not all(
            stable_voter_reports(s, {group: successors}, backend=cluster.backend)
            for s in snapshots
        ):
            return False
        if not all(
            (
                cluster.data_volumes[n - 4]
                / f"data-{n}-replicas"
                / f"quepaxa-data-admitted-{group}-epoch-2"
            ).is_file()
            for n in successors
        ):
            return False
        if outage:
            # Failure repair has no operator drain record.
            return True
        status = requests.get(url, headers=internal_service_headers(), timeout=5)
        if status.status_code == 503:
            return False
        return _check_response(status)["safe_to_terminate"]

    if not wait_until(admitted, timeout_s=90):
        status = requests.get(url, headers=internal_service_headers(), timeout=5)
        snapshots = cluster.last_metadata_snapshots
        observed = [roster(s) if s else None for s in snapshots]
        reports = _membership_observation(snapshots, group, successors)
        pytest.fail(
            f"expected {successors}, observed {observed}, reports={reports}, shutdown={status.text[:600]}\n"
            f"{cluster.debug_logs()}"
        )
    activation = None
    if cluster.backend == "quepaxa":
        activation = cluster._assert_activation(group, original, successors, roots)
    assert check(successors, docs) == chunks
    assert provider.stats() == cut
    for proc in cluster.data_procs:
        proc.kill()
        proc.wait(timeout=10)
    for node in successors:
        audit(node)
    if disks:
        key_ids = raft_ids.copy()
        key_ids[successor] = "replacement"
        active = _assert_table_protection(
            cluster,
            topology[1],
            markers,
            selected_nodes=successors,
            raft_key_ids=key_ids,
            quepaxa_epoch=2,
        )
        assert stores.keys().isdisjoint(active)
        assert set(stores.values()).isdisjoint(active.values())
    if outage and not disks:
        audit(outgoing)
    majority = {incoming, min(original)}
    cluster.restart_crashed_nodes(metadata=False, indices=[n - 4 for n in majority])
    offline = tuple(n - 4 for n in cluster.data_node_ids if n not in majority)
    new_target = secrets.token_hex(24)
    fresh = {new_target: {"body": secrets.token_hex(24)}}
    if graph:
        fresh[new_target]["title"] = terms[2]
    markers.extend(_retained_row_markers({"destination": new_target}))
    _batch_cluster_docs_when_writable(
        cluster,
        session,
        table,
        inserts=fresh,
        api_url=writer,
        offline_data=offline,
    )
    assert check(majority, docs | fresh) == chunks
    if disks:
        assert not cluster.data_volumes[outgoing - 4].exists()
        assert provider.stats() == cut
        if leann:
            # Replace a graph member on the new majority. Both the offline
            # survivor and the rewrapped voters must learn the new winner.
            replace_profile(writer, offline)
            updated = check(majority, docs | fresh)
            assert provider.stats() == cut
        if generated:
            # Exercise new inference only for a deliberate source update. Swap
            # the ranking to distinguish the recovered cut from the new one.
            provider.allow_all_requests()
            docs = {
                key: {"content": (word + " revised ") * 5 + word + " end"}
                for key, word in zip(keys, ("beta", "alpha"), strict=True)
            }
            if graph:
                # Keep the old target readable to distinguish removal of its
                # reverse edge from disappearance of the destination row.
                docs[keys[0]]["parent_id"] = new_target
                for key, term in zip(keys, terms[3:], strict=True):
                    docs[key]["title"] = term
            probes = [
                ("generated", [1.0, 0.0, 0.0], keys[1]),
                ("generated", [0.0, 1.0, 0.0], keys[0]),
            ]
            result = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=docs,
                api_url=writer,
                offline_data=offline,
                sync_level="full_index",
                timeout_s=60,
            )
            assert result is not None and result["inserted"] == len(docs)
            updated = check(majority, docs | fresh)
            if chunked:
                assert updated != chunks
            provider.deny_requests()
            previous = cut
            cut = provider.stats()
            assert cut["successful_requests"] > previous["successful_requests"]
        for row in docs.values():
            markers.extend(_retained_row_markers(row))
        markers.extend(_retained_row_markers(fresh[new_target]))
        for node in majority:
            proc = cluster.data_procs[node - 4]
            proc.kill()
            proc.wait(timeout=10)
            audit(node)
        # Rejoin the survivor that missed the overwrite under the new roster.
        if mixed and cluster.backend == "quepaxa" and kind != "mixed-cold":
            # Establish the updated cut on the cold majority before the
            # stale voter starts proposing work from its earlier checkpoint.
            cluster.restart_crashed_nodes(
                metadata=False, indices=[n - 4 for n in majority]
            )
            assert check(majority, docs | fresh) == updated
            assert provider.stats() == cut
            (returning,) = successors - majority
            cluster.restart_crashed_node(metadata=False, index=returning - 4)
        else:
            cluster.restart_crashed_nodes(
                metadata=False, indices=[n - 4 for n in successors]
            )
        assert check(successors, docs | fresh) == updated
        assert not cluster.data_volumes[outgoing - 4].exists()
        # Finish the rollout against the admitted roster only.
        # Require the same stable reports and admission budget as initial
        # placement when both index families have to recover together.
        rollout_timeout = 90 if mixed and cluster.backend == "quepaxa" else 30
        for node in [incoming, *sorted(successors - {incoming} - rotated.keys())]:
            assert wait_until(admitted, timeout_s=rollout_timeout), (
                _membership_observation(
                    cluster.last_metadata_snapshots, group, successors
                ),
                cluster.debug_logs(),
            )
            rotate(node, successors, docs | fresh)
            assert wait_until(admitted, timeout_s=rollout_timeout), (
                _membership_observation(
                    cluster.last_metadata_snapshots, group, successors
                ),
                cluster.debug_logs(),
            )
            assert check(successors, docs | fresh) == updated
            assert provider.stats() == cut
        assert rotated.keys() == successors

        def stop_and_audit():
            for node in successors:
                proc = cluster.data_procs[node - 4]
                proc.kill()
                proc.wait(timeout=10)
            return {node: paths for node in successors if (paths := audit(node))}

        # Catch-up can append after an empty or nonempty CURRENT prefix.
        # Recover the active tails on every voter before the exact-extent
        # inventory. Frame authentication alone cannot establish commitment.
        stop_and_audit()
        for _ in range(3):
            cluster.restart_crashed_nodes(
                metadata=False, indices=[n - 4 for n in successors]
            )
            assert check(successors, docs | fresh) == updated
            assert provider.stats() == cut
            pending = stop_and_audit()
            if not pending:
                break
        assert not pending, pending
        inventories = []
        for node in successors:
            root = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
            receipts, inspect = rotated[node]
            for name, receipt in receipts.items():
                assert (
                    file_sha256(root / name / "directory.key").hex()
                    == receipt["sha256"]
                )
            inventories.append(json.loads(inspect("--inventory-profile", "rotated")))
        cold_plan = _audit_replacement_primaries(
            cluster,
            inventories,
            successor,
            lost_scope,
            graph=graph,
            leann=leann,
            generated=generated,
        )
        full_audit, snapshot_key = _audit_live_replacement(
            cluster, successors, group, successor, cold_plan, original, activation
        )
        cluster.restart_crashed_nodes(
            metadata=False, indices=[n - 4 for n in successors]
        )
        assert check(successors, docs | fresh) == updated
        assert not cluster.data_volumes[outgoing - 4].exists()

        def verify_replacement():
            assert check(successors, docs | fresh) == updated
            assert provider.stats() == cut
            assert not cluster.data_volumes[outgoing - 4].exists()

        # Reconcile consensus storage and the rotated primaries against
        # the same stopped cut before rolling the replacement roster.
        approved = ["data", "data_snapshot", "replacement", "wal"]
        if cluster.backend == "quepaxa":
            approved.append("metadata")
        _roll_audited_voters(
            cluster,
            table,
            topology,
            docs | fresh,
            *full_audit,
            approved,
            verify_replacement,
            voters=successors,
            admitted=admitted,
            expected_snapshot_key=snapshot_key,
        )
        _verify_rotated_recovery(
            cluster,
            cold_plan,
            successor,
            successors,
            lost_scope,
            retained_primary,
            markers,
        )
        if cluster.backend == "quepaxa":
            assert (
                cluster._assert_activation(group, original, successors, roots)
                == activation
            )
    return cut


def _rewrap_replacement_primary(cluster, group, node, ring, successor):
    root = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
    return _rewrap_stopped_groups(cluster, root, (group,), ring, successor)


def _rewrap_stopped_groups(
    cluster,
    root,
    groups,
    ring,
    successor,
    *,
    held=None,
    history_ring=None,
    expect_open=False,
):
    root = root.resolve(strict=True)
    key_id = json.loads(successor.read_text())["active"]
    identity = (root / "root_identity.checkpoint").read_bytes()
    plan = cluster.root / f"rotation-{root.name}.json"
    command = [
        sys.executable,
        "-B",
        REPO_ROOT.parent / "scripts/rewrap_stopped_voter.py",
        "--antfly",
        cluster.cli_binary,
        "--backend",
        cluster.backend,
        "--root",
        root,
        "--root-id",
        identity[12:28].hex(),
        *(arg for group in groups for arg in ("--group", str(group))),
        "--current",
        ring,
        "--successor",
        successor,
    ]

    if held:
        command.extend(["--retained-keyring", history_ring])

    if expect_open:
        result = subprocess.run(command, capture_output=True, timeout=15)
        assert (
            result.returncode != 0 and b"voter root is still open" in result.stderr
        ), result.stderr[:256]
        assert not result.stdout and not plan.exists()
        return

    def invoke(*args):
        result = subprocess.run([*command, *args], capture_output=True, timeout=60)
        if result.returncode:
            raise AssertionError(
                (
                    result.stderr,
                    [str(p.relative_to(root)) for p in root.glob("group-*/table-db*")],
                )
            )
        return result.stdout

    plan.write_bytes(invoke())
    approved = json.loads(plan.read_bytes())
    assert approved["version"] == 2
    if held:
        assert {
            name: row["sha256"] for name, row in approved["retained_stores"].items()
        } == held
    before = approved["stores"]
    assert approved["storage_modes"] == {
        name: {
            "kind": (
                "wal_protection"
                if (root / name / "wal/index").is_file()
                else "unlogged_protection"
            ),
            "sha256": file_sha256(root / name / "wal.protection").hex(),
        }
        for name in before
    }
    count = 1 + 2 * len(groups)
    assert len(before) == count
    command.extend(["--plan", plan, "--expect-plan-sha256", file_sha256(plan).hex()])
    assert set(json.loads(invoke())["pending"]) == set(before)
    # Discard the first reply. A new process must recover progress from
    # authenticated envelopes, without trusting the caller's cursor.
    invoke("--max-envelopes", "1")
    partial = json.loads(invoke())
    assert len(partial["pending"]) == count - 1
    completion = cluster.root / f"rotation-{root.name}-completed.json"
    completion.write_bytes(invoke("--max-envelopes", str(count - 1)))
    final = json.loads(completion.read_bytes())
    assert final["phase"] == "rewrapped" and not final["pending"]
    assert json.loads(invoke("--max-envelopes", str(count))) == final
    for name, row in final["stores"].items():
        assert row["store_id"] == before[name]["store_id"]
        assert row["wrapping_key_id"] == key_id
        assert row["sha256"] != before[name]["sha256"]
    directories = [_session_directory(root, identity)]
    for group in groups:
        directories.extend(
            _table_directory_stores(root, group, identity, cluster.backend)
        )
    for path, owner in directories:
        _verify_directory_key(cluster.cli_binary, path, owner, successor, key_id)
        _verify_directory_key(
            cluster.cli_binary, path, owner, ring, None, require_unavailable=True
        )
    return final["stores"], invoke


def _assert_graph_and_text_inventory(copies):
    primaries = {
        Path(row["path"]).parent
        for row in copies
        if row["format"] == "directory_key"
        and Path(row["path"]).parent.name == "table-db"
    }
    assert primaries
    verify_text_inventory(primaries, copies)
    verify_graph_inventory(primaries, copies)


def _audit_rotated_copies(
    cluster,
    copies,
    roots,
    successor,
    key_id,
    *,
    predecessor=False,
    history=None,
    additional_keys=(),
):
    manifest = cluster.root / (
        "predecessor.json" if predecessor else "rotated-primaries.json"
    )
    manifest.write_text(json.dumps(dict(version=1, copies=copies)))
    profiles = cluster.root / "rotated-primary-profiles.json"
    mappings = {"rotated": {"keyring": str(successor)}}
    if history:
        mappings["history"] = {"keyring": str(history)}
    profiles.write_text(json.dumps(mappings))
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
            manifest,
            "--antfly",
            cluster.cli_binary,
            "--keyring-profiles",
            profiles,
            "--require-key-descriptors",
            "--retiring-key",
            key_id,
            *(arg for item in additional_keys for arg in ("--retiring-key", item)),
            *(arg for root in roots for arg in ("--directory-envelope-root", root)),
        ],
        capture_output=True,
        timeout=120,
    )
    assert result.returncode == (0 if predecessor else 1), (
        result.stderr,
        result.stdout[:1024],
    )
    report = json.loads(result.stdout)
    assert {row["ref"]: row["status"] for row in report["copies"]} == {
        row["ref"]: "verified_other_key"
        if predecessor or (history and row["recovery_profile"] != "history")
        else "requires_key"
        for row in copies
    }
    return manifest, report


def _audit_replacement_primaries(
    cluster, inventories, successor, lost_scope, *, graph, leann, generated
):
    """Reconcile all three new primary inventories, excluding the lost disk."""
    assert len(inventories) == 3
    copies = [row for inventory in inventories for row in inventory["copies"]]
    envelopes = [row for row in copies if row["format"] == "directory_key"]
    assert len(envelopes) == 9
    roots = [
        Path(row["path"]).parent
        for row in envelopes
        if Path(row["path"]).parent.name != "change_journal"
    ]
    assert len(set(roots)) == 6
    primaries = {root for root in roots if root.name == "table-db"}
    if leann:
        # LEANN stores a graph artifact without a dense posting WAL.
        verify_leann_inventory(
            primaries,
            copies,
            "profiles",
            replicated=cluster.backend == "quepaxa",
            binary=cluster.cli_binary,
            keyring_profiles={"rotated": {"keyring": successor}},
        )
    if generated:
        verify_vector_inventory(primaries, copies)
    if graph:
        for inventory in inventories:
            _assert_graph_and_text_inventory(inventory["copies"])
    manifest, report = _audit_rotated_copies(
        cluster, copies, roots, successor, "replacement"
    )
    _assert_independent_journals(copies, {row["ref"]: row for row in report["copies"]})
    dependencies = _check_voter_fleet(
        manifest, roots, report, ["replacement"], 1, lost_scope=lost_scope, rotated=True
    )
    assert len(dependencies["scopes"][0]["resources"]) == len(copies)
    (rotated_key,) = dependencies["key_index"]
    assert rotated_key["key_reference"] == "replacement"
    assert {row["resource_index"] for row in rotated_key["resources"]} == set(
        range(len(copies))
    )
    return _prepare_rotated_recovery(cluster, copies, roots, successor)


def _collect_quepaxa_replacement(
    cluster, successors, group, original, activation, profiles
):
    voters = []
    placements = []
    for node in sorted(successors):
        disk = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
        identity = (disk / "root_identity.checkpoint").read_bytes()[12:28].hex()
        wal = disk / QuePaxaShard.wal_path(group, node, 2)
        placements.append(
            (disk, QuePaxaShard(group, _quepaxa_application(wal, group), 2))
        )
        voters.append((str(node), disk, identity, "WAL", "DATA", "PRIMARY"))
    archives = _pin_quepaxa_archives(cluster, successors, activation)
    assert archives and archives.keys() <= original
    histories = []
    for node, (disk, path, digest) in archives.items():
        application, pin = _archive_pin(
            cluster, original, activation, node, path, digest
        )
        histories.append((disk, application, "WAL", pin))
    inventory = quepaxa_inventory.collect(
        cluster.catalog_incarnation,
        sorted(successors),
        (),
        voters,
        disk_shards=placements,
        histories=histories,
        antfly=Path(cluster.cli_binary),
        keyring_profiles=profiles,
    )
    return inventory, [v[1] for v in voters]


def _collect_raft_replacement(cluster, successors, group, profiles):
    voters = []
    roots = []
    scope = cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]
    for node in sorted(successors):
        disk = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
        identity = (disk / "root_identity.checkpoint").read_bytes()
        ((wal, owner),) = _raft_wal_directories(disk, node, [group], identity)
        voter = wal.parent.parent
        voters.append((voter, owner, scope))
        roots.extend(
            [
                voter,
                voter.parent / "table-db",
                disk / "data-apply-store",
                disk / f"data-apply-groups/group-{group}",
                disk / "api-transaction-sessions",
            ]
        )
    inventory = raft_inventory.collect(
        voters,
        members=sorted(successors),
        tables=[(v, "PRIMARY") for v, _, _ in voters],
        voter_profiles=[(v, "WAL", "DATA_SNAPSHOT") for v, _, _ in voters],
        apply_profiles=[(v, "DATA") for v, _, _ in voters],
        antfly=Path(cluster.cli_binary),
        keyring_profiles=profiles,
    )
    return inventory, roots


def _audit_live_replacement(
    cluster, successors, group, successor, primary_plan, original, activation
):
    """Pin the complete stopped voter inventory before rolling recovery."""
    root = cluster.root
    profiles = root / "replacement-profiles.json"
    prefix = f"ANTFLY_{cluster.backend.upper()}_"
    roles = ["WAL", "DATA"]
    if cluster.backend == "raft":
        roles.append("DATA_SNAPSHOT")
    profiles.write_text(
        json.dumps(
            {
                "PRIMARY": {"keyring": str(successor)},
                **{
                    role: {"keyring": cluster.process_env[prefix + role + "_KEYRING"]}
                    for role in roles
                },
            }
        )
    )
    if cluster.backend == "raft":
        inventory, roots = _collect_raft_replacement(
            cluster, successors, group, profiles
        )
    else:
        inventory, roots = _collect_quepaxa_replacement(
            cluster, successors, group, original, activation, profiles
        )
    base = root / "replacement-live.json"
    base.write_text(json.dumps(inventory))
    primary = json.loads(primary_plan.read_bytes())
    (prior,) = primary["fleet_retiring_keys"]
    (scope,) = primary["scopes"]
    rotated = json.loads((root / scope["inventory"]).read_bytes())

    require_rotated_primaries(
        rotated["copies"], inventory["copies"], primary_profile="PRIMARY"
    )
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
            base,
            "--antfly",
            cluster.cli_binary,
            "--keyring-profiles",
            profiles,
            "--require-key-descriptors",
            "--retiring-key",
            prior,
            *(arg for disk in roots for arg in ("--directory-envelope-root", disk)),
        ],
        env=cluster.process_env,
        capture_output=True,
        timeout=120,
    )
    assert result.returncode == 0, (result.stderr, result.stdout[:1024])
    report = json.loads(result.stdout)
    transfer_scope = None
    if any(row["format"] == "raft_snapshot" for row in inventory["copies"]):
        transfer_scope = cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]
    _check_voter_fleet(base, roots, report, [prior], 0, transfer_scope=transfer_scope)
    settings = json.loads((root / "replacement-live-plan.json").read_bytes())
    snapshots = any(
        row["format"] == "raft_snapshot" or "quepaxa_generation" in row
        for row in inventory["copies"]
    )
    audit = settings, {row["ref"]: row for row in report["copies"]}, profiles
    return audit, "data_snapshot" if snapshots else None


def _prepare_rotated_recovery(cluster, copies, roots, successor):
    # Audit the predecessor while the stores are fenced. Clearance must
    # wait until a subsequent restart under the successor alone.
    predecessors = {
        json.loads((cluster.root / f"rotation-{root.parent.name}.json").read_bytes())[
            "current"
        ]["id"]
        for root in roots
        if root.name == "api-transaction-sessions"
    }
    (prior,) = predecessors
    manifest, report = _audit_rotated_copies(
        cluster, copies, roots, successor, prior, predecessor=True
    )
    return _check_voter_fleet(manifest, roots, report, [prior], 2, rotated=True)


def _verify_rotated_recovery(
    cluster, plan, successor, voters, lost_scope, retained_primary, markers
):
    """Called only after cold restart, quorum progress and direct local reads."""
    settings = json.loads(plan.read_bytes())
    (scope,) = settings["scopes"]
    inventory = json.loads((plan.parent / scope["inventory"]).read_bytes())
    keys = {
        Path(item["path"]): item
        for item in inventory["copies"]
        if item["format"] == "directory_key"
    }
    by_node = {f"data-{node}-replicas": node for node in voters}
    roster, observations, expected, stores = [], [], {}, {}
    cluster_id = cluster.catalog_incarnation
    for pin in scope["voter_rotations"]:
        root = Path(pin["root"])
        node = by_node.pop(root.name)
        approved = json.loads((plan.parent / pin["plan"]).read_bytes())
        key_id = approved["successor"]["id"]
        member = dict(
            cluster=cluster_id,
            voter=str(node),
            scope_id=scope["id"],
            rollout=scope["inventory_sha256"],
        )
        opened = {}
        stores[node] = {}
        for name in approved["stores"]:
            directory = root / name
            item = keys.pop(directory / "directory.key")
            receipt = _verify_directory_key(
                cluster.cli_binary, directory, item["owner"], successor, key_id
            )
            ref = item["ref"]
            stores[node][ref] = (directory, item["owner"], successor)
            opened[ref] = dict(
                store_id=receipt["store_id"],
                wrapping_key_id=key_id,
                envelope_sha256=receipt["sha256"],
            )
            expected[ref] = (node, pin["plan_sha256"])
        roster.append(
            dict(
                **member,
                data_root_id=approved["root_id"],
                stores=dict.fromkeys(opened, key_id),
            )
        )
        observations.append(
            dict(
                **member,
                stores=opened,
                inventory_sha256=scope["inventory_sha256"],
                cold_reopen=True,
                local_read=True,
                quorum_healthy=True,
                recovered_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            )
        )
    assert not keys and not by_node
    evidence = plan.parent / "rotated-recovery.json"
    evidence.write_text(json.dumps(dict(version=1, voters=observations)))
    settings.update(
        version=4,
        voter_recovery=dict(
            roster=roster,
            path=evidence.name,
            sha256=file_sha256(evidence).hex(),
        ),
    )

    def verify(document, code):
        path = plan.parent / "rotated-recovery-plan.json"
        path.write_text(json.dumps(document))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
                path,
                "--dependency-manifest",
            ],
            capture_output=True,
            timeout=30,
        )
        assert result.returncode == code, (result.stderr, result.stdout[:2000])
        return json.loads(result.stdout)

    verified = verify(settings, 0)
    assert verified["fleet"]["voter_recovery"]["store_count"] == len(expected)
    (manifest,) = verified["dependency_manifest"]["scopes"]
    assert {
        item["resource"]["ref"]: (
            item["voter_recovery"]["node_id"],
            item["voter_recovery"]["rotation_plan_sha256"],
        )
        for item in manifest["resources"]
        if item["resource"]["format"] == "directory_key"
    } == expected

    # An entire rotated store cannot be reclassified as historical to
    # avoid reporting its cold reopen, even with matching receipt pins.
    partial = json.loads(json.dumps(settings))
    member = partial["voter_recovery"]["roster"][0]
    session = next(ref for ref in member["stores"] if "api-transaction-sessions" in ref)
    del member["stores"][session]
    partial["voter_recovery"]["retained_directories"] = {scope["id"]: [session]}
    incomplete = json.loads(evidence.read_bytes())
    del incomplete["voters"][0]["stores"][session]
    omitted = plan.parent / "partial-recovery.json"
    omitted.write_text(json.dumps(incomplete))
    partial["voter_recovery"].update(
        path=omitted.name, sha256=file_sha256(omitted).hex()
    )
    rejected = verify(partial, 2)
    assert "dependency_manifest" not in rejected
    assert "approved voter rotation" in rejected["fleet"]["voter_recovery"]["reason"]

    if retained_primary is not None:
        # The new quorum has advanced both indexes and can recover without
        # the old key. Its clearance must not extend to the pre-loss image.
        root, copies, rings = retained_primary
        _assert_markers_absent(root, markers)
        envelopes = [row for row in copies if row["format"] == "directory_key"]
        assert {Path(row["path"]).parent for row in envelopes} == {
            root,
            root / "change_journal",
        }
        for row in envelopes:
            _verify_directory_key(
                cluster.cli_binary,
                Path(row["path"]).parent,
                row["owner"],
                successor,
                None,
                require_unavailable=True,
            )
        inventory = plan.parent / "retained-mixed.json"
        inventory.write_text(json.dumps(dict(version=1, copies=copies)))
        retiring = settings["fleet_retiring_keys"]
        coverage, report = _audit_stopped_volume(
            cluster, root, inventory, rings, retiring, copies, lost=False
        )
        assert coverage["envelope_count"] == 2 and coverage["secondary_index_sha256"]
        _assert_independent_journals(
            copies, {row["ref"]: row for row in report["copies"]}
        )
        settings["scopes"].append(
            _stopped_volume_scope("retained", root, inventory, report, retiring)
        )
        # A complete live roster still leaves the offline envelopes unaccounted for.
        unclassified = verify(settings, 2)
        assert "dependency_manifest" not in unclassified
        assert unclassified["fleet"]["unverified_scopes"] == []
        assert (
            "directory envelope missing"
            in unclassified["fleet"]["voter_recovery"]["reason"]
        )
        settings["voter_recovery"]["retained_directories"] = {
            "retained": [row["ref"] for row in envelopes]
        }
        retained = verify(settings, 1)
        assert retained["status"] == "retirement_dependency"
        recovery = retained["fleet"]["voter_recovery"]
        assert recovery["status"] == "verified"
        assert recovery["store_count"] == len(expected)
        assert recovery["retained_directory_count"] == 2
        (archive,) = [
            item
            for item in retained["dependency_manifest"]["scopes"]
            if item["id"] == "retained"
        ]
        assert {
            item["resource"]["ref"]: item["sha256"] for item in archive["resources"]
        } == {row["ref"]: row["sha256"] for row in copies}
        (prior,) = retained["fleet"]["keys"]
        assert {(dep["scope_id"], dep["ref"]) for dep in prior["dependencies"]} == {
            ("retained", row["ref"]) for row in copies
        }

    # A retained table cannot attest to the rest of the lost voter disk.
    started, lost = lost_scope
    settings["not_before"] = min(started, settings["not_before"])
    settings["scopes"].append(lost)
    settings["fleet_retiring_keys"] = sorted(
        set(settings["fleet_retiring_keys"] + lost["retiring_keys"])
    )
    blocked = verify(settings, 2)
    assert blocked["status"] == "unverified"
    assert "dependency_manifest" not in blocked
    assert blocked["fleet"]["unverified_scopes"] == ["lost"]
    if retained_primary is not None:
        decisions = {row["key"]: row for row in blocked["fleet"]["keys"]}
        assert decisions[prior["key"]]["status"] == "unverified"
        assert decisions[prior["key"]]["dependencies"] == prior["dependencies"]


def _exercise_raft_replacement(
    request, monkeypatch, outage, shards, *, provider=None, chunked=False
):
    from encrypted_volumes import encrypted_image
    from test_scaling import (
        MultiNodeScalingCluster,
        _all_metadata_snapshots,
        _assert_docs_readable,
        _insert_docs,
        _wait_for_group_count,
        _wait_node_shutdown_phase,
    )

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("raft-drain") as work:
        monkeypatch.setenv("TMPDIR", str(work))
        monkeypatch.setenv("ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE", secrets.token_hex(16))
        transfer = outage and shards == 1 and provider is None
        if transfer:
            monkeypatch.setenv("ANTFLY_RAFT_CHECKPOINT_ENTRIES", "12")
        rotate = outage and shards == 2
        rings = {}
        ids = {}
        for role in ("PRIMARY", "DATA", "DATA_SNAPSHOT", "WAL"):
            ids[role] = f"old-{role}" if rotate else "test"
            if transfer and role == "DATA_SNAPSHOT":
                ids[role] = "initial-transfer"
            ring = work / f"{role}.json"
            ring.touch(mode=0o600)
            ring.write_text(
                json.dumps(
                    {
                        "active": ids[role],
                        "keys": [{"id": ids[role], "key": secrets.token_hex(32)}],
                    }
                )
            )
            monkeypatch.setenv(f"ANTFLY_RAFT_{role}_KEYRING", str(ring))
            rings[role] = ring
        monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
        cluster = MultiNodeScalingCluster(
            binary,
            initial_data_node_count=4,
            replication_factor=3,
            root_parent=work,
            metadata_auth=True,
        )
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            _enroll_scaling_roots(cluster)
            table = f"encrypted_drain_{time.time_ns()}"
            cluster.create_table(table, num_shards=shards)
            groups = _wait_for_group_count(cluster, table, min_count=shards)
            assert len(groups) == shards

            def documents(stage):
                return {
                    f"{prefix}:{stage}": {"body": secrets.token_hex(32)}
                    for prefix in ("0", "z")[:shards]
                }

            initial = documents("seed")
            fresh = documents("new")
            # Transfer both row-derived and explicit adjacency to the new voter.
            graph = shards == 1 and provider is None
            if graph:
                source, destination, redirect = (
                    secrets.token_hex(24) for _ in range(3)
                )
                initial["0:seed"]["parent_id"] = destination
            if provider:
                _create_generated_index(
                    requests,
                    cluster.live_data_api_urls[0],
                    table,
                    provider,
                    chunked=chunked,
                )
                initial.update(documents("second"))
                for row, word in zip(initial.values(), ("alpha", "beta"), strict=True):
                    row["content"] = (word + " body ") * 5 + word + " tail"
                probes = [
                    ("generated", [1.0, 0.0, 0.0], "0:seed"),
                    ("generated", [0.0, 1.0, 0.0], "0:second"),
                ]
            _insert_docs(cluster, table, initial)
            if graph:
                _create_graph_index(
                    requests, cluster.live_data_api_urls[0], table, with_field=True
                )

            def roster():
                snapshots = _all_metadata_snapshots(cluster)
                if not snapshots:
                    return None
                rosters = [
                    {
                        group: {
                            item["record"]["local_node_id"]
                            for item in snap["placement_intents"]
                            if item["record"]["group_id"] == group
                            and item["serving_state"] == "serving"
                        }
                        for group in groups
                    }
                    for snap in snapshots
                ]
                if all(len(v) == 3 for v in rosters[0].values()) and all(
                    r == rosters[0] for r in rosters
                ):
                    return rosters[0]
                return None

            original = wait_until(roster, timeout_s=60)
            assert original, cluster.debug_logs()
            # Two RF3 groups on four nodes share at least two voters.
            before = set.intersection(*original.values())
            outgoing = max(before)
            nodes = {node["id"]: node for node in cluster.data_nodes}
            after = nodes.keys() - {outgoing}
            expected = dict.fromkeys(groups, after)
            snapshot = cluster.metadata_snapshot()
            (table_id,) = {
                r["table_id"] for r in snapshot["ranges"] if r["group_id"] in groups
            }

            def check_local(voters, docs):
                _assert_local_rows_at(
                    cluster,
                    snapshot,
                    [cluster.data_base_url_for_node(nodes[node]) for node in voters],
                    (table_id, groups),
                    docs,
                )

            # Keep edges in the same group. Cross-shard traversal has a
            # separate routing contract from replacement of a single voter.
            if graph:
                original_edge = GraphEdge(source, destination)
                moved_edge = GraphEdge(source, redirect, (destination,))

                def check_edge(voters, edge):
                    apis = [
                        cluster.data_api_url_for_node(nodes[node]) for node in voters
                    ]
                    _check_graph_edge(requests, cluster, apis, table, edge)
                    _check_graph_edge(
                        requests,
                        cluster,
                        apis,
                        table,
                        GraphEdge("0:seed", edge.target, edge.previous),
                        edge_type="parent",
                    )
                    check_local(
                        voters,
                        {
                            key: {"title": "destination"}
                            for key in (*edge.previous, edge.target)
                        },
                    )

                def write_edge(voters, edge):
                    # A write acknowledgment alone does not establish the
                    # pre-replacement index cut, especially during repair.
                    api = cluster.data_api_url_for_node(nodes[min(voters)])
                    docs = edge.documents()
                    if edge.previous:
                        initial["0:seed"]["parent_id"] = edge.target
                        docs["0:seed"] = initial["0:seed"]
                    response = requests.post(
                        f"{api}/tables/{table}/batch",
                        json={"inserts": docs, "sync_level": "full_index"},
                        timeout=35,
                    )
                    assert _check_response(response)["inserted"] == len(docs)

                write_edge(before, original_edge)
                check_edge(before, original_edge)

                # The explicit source contains only _edges. It contributes
                # a graph node, while only the seed and destination are rows.
                # Wait for this distinction to reach placement before drain.
                observed_counts = {}

                def primary_counts_ready():
                    nonlocal observed_counts
                    snap = cluster.metadata_snapshot()
                    observed_counts = {
                        store["store_id"]: report["doc_count"]
                        for store in snap["stores"]
                        for report in store.get("group_statuses", ())
                        if report["group_id"] in groups and store["store_id"] in before
                    }
                    return observed_counts == dict.fromkeys(before, 2)

                if not wait_until(primary_counts_ready, timeout_s=30):
                    pytest.fail(
                        f"Expected two primary rows on each voter, observed {observed_counts!r}\n"
                        f"{cluster.debug_logs()}"
                    )

            initial_chunks = {}

            def check_generated(voters):
                apis = [cluster.data_api_url_for_node(nodes[node]) for node in voters]
                _check_vector_probes(cluster, requests, table, probes, apis=apis)
                if chunked:
                    observed = _generated_chunks(
                        requests, apis, table, ("0:seed", "0:second"), initial
                    )
                    if not initial_chunks:
                        initial_chunks.update(observed)
                    assert observed == initial_chunks

            check_local(before, initial)
            if provider:
                for node in before:
                    api = cluster.data_api_url_for_node(nodes[node])
                    url = f"{api}/tables/{table}/indexes/generated"
                    assert wait_until(
                        lambda: ready_index_status(
                            _check_response(requests.get(url, timeout=5)),
                            until="complete",
                            require_query_fresh=True,
                        ),
                        timeout_s=45,
                    ), cluster.debug_logs()
                check_generated(before)
                provider.deny_requests()
                provider_cut = provider.stats()
                assert provider_cut["successful_requests"] > 0
            if outage:
                # Establish a committed cut the lost voter cannot supply.
                proc = cluster.data_proc_by_node_id[outgoing]
                proc.kill()
                proc.wait(timeout=10)
                missed = documents("missed")
                _insert_docs(cluster, table, missed)
                initial.update(missed)
                check_local(before & after, initial)
            cluster.request_node_shutdown(outgoing)

            def finalize_shutdown():
                complete, status = _wait_node_shutdown_phase(
                    cluster, outgoing, "complete", timeout_s=90
                )
                if not complete or not complete["safe_to_terminate"]:
                    view = cluster.metadata_snapshot()
                    placements = [
                        (item["record"]["local_node_id"], item["serving_state"])
                        for item in view["placement_intents"]
                        if item["record"]["group_id"] in groups
                    ]
                    progress = [
                        (store["store_id"], report)
                        for store in view["stores"]
                        for report in store.get("group_statuses", ())
                        if report["group_id"] in groups
                    ]
                    pytest.fail(
                        f"Raft drain incomplete for voter {outgoing}: {status!r}\n"
                        f"expected roster {expected!r}, placements {placements!r}\n"
                        f"replication progress {progress!r}\n"
                        f"{cluster.debug_logs()}"
                    )
                cluster.stop_data_node(outgoing)
                cluster.finalize_node_shutdown(outgoing)

            if not outage:
                finalize_shutdown()
            assert wait_until(lambda: roster() == expected, timeout_s=60), (
                cluster.debug_logs()
            )
            _insert_docs(cluster, table, fresh)
            _assert_docs_readable(
                cluster, table, initial | fresh, consistency="read_index"
            )
            check_local(after, initial | fresh)

            def replacement_applied():
                snapshots = _all_metadata_snapshots(cluster)
                return snapshots and all(
                    _raft_roster_applied(snap, expected) for snap in snapshots
                )

            assert wait_until(replacement_applied, timeout_s=60), cluster.debug_logs()
            if provider:
                check_generated(after)
                assert provider.stats() == provider_cut, "replacement"
            # Force the replacement to participate in quorum. One survivor
            # alone cannot recover the new roster or admit a fresh append.
            for node in after:
                proc = cluster.data_proc_by_node_id[node]
                proc.kill()
                proc.wait(timeout=10)
            # Include each group's incoming voter and omit a common survivor.
            majority = after - {max(before & after)}
            for node in majority:
                cluster._start_data_node(nodes[node])
            tail = documents("cold")
            _insert_docs(cluster, table, tail)
            check_local(majority, initial | fresh | tail)
            _assert_docs_readable(
                cluster, table, initial | fresh | tail, consistency="read_index"
            )
            if provider:
                check_generated(majority)
                assert provider.stats() == provider_cut, "cold"
            if graph:
                check_edge(majority, original_edge)
                write_edge(majority, moved_edge)
                check_edge(majority, moved_edge)
            if transfer:
                # Cold voters must renegotiate transfer on the new roster.
                # Keep the removed voter down throughout the new admission.
                (recipient,) = after - majority
                cluster._start_data_node(nodes[recipient])
                check_local(after, initial | fresh | tail)

                (group,) = groups
                (incoming,) = after - before

                def snapshots_for(node):
                    directory = (
                        cluster.root
                        / f"data-{node}-replicas"
                        / f"group-{group}"
                        / f"node-{node}"
                        / "snapshots"
                    )
                    return set(directory.glob("state-*.snap"))

                def published():
                    return {
                        (node, path.name)
                        for node in majority
                        for path in snapshots_for(node)
                    }

                before_admission = published()
                for i in range(30):
                    batch = documents(f"admit-{i}")
                    _insert_docs(cluster, table, batch)
                    tail.update(batch)
                    if published() - before_admission:
                        break
                publications = published() - before_admission
                assert publications, cluster.debug_logs()
                check_local(after, initial | fresh | tail)
                # Always exercise the replacement as donor or recipient.
                # A transfer between the two original voters misses the
                # relocation history carried by the incoming placement.
                if all(node != incoming for node, _ in publications):
                    recipient = incoming
                    majority = after - {recipient}
                cluster.stop_data_node(recipient)
                previous_payloads = snapshots_for(recipient)

                # Preserve a pre-rotation cut independently of live compaction.
                # The donor ring changes atomically while the quorum is online.
                def pin_published_cut():
                    paths = {
                        (node, path.name): path
                        for node in majority
                        for path in snapshots_for(node)
                    }
                    if not paths:
                        return None
                    source_id = max(paths, key=lambda pair: int(pair[1].split("-")[1]))
                    source = paths[source_id]
                    retained_dir = source.parent / "retained"
                    retained_dir.mkdir(exist_ok=True)
                    retained = retained_dir / f"{secrets.token_hex(32)}.snap"
                    try:
                        retained.hardlink_to(source)
                    except FileNotFoundError:
                        # Live compaction published a newer cut between listing
                        # and linking. Re-enumerate instead of guessing its name.
                        return None
                    return set(paths), source_id[0], retained

                pinned = wait_until(pin_published_cut, timeout_s=30, interval_s=0.2)
                assert pinned, cluster.debug_logs()
                missed_cut, donor, retained = pinned
                original_transfer = work / "original-transfer.json"
                original_transfer.hardlink_to(rings["DATA_SNAPSHOT"])
                successor = _rotate_transfer_ring(work, rings["DATA_SNAPSHOT"])
                transfer_setting = "ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING"
                scope = cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]
                for i in range(28):
                    batch = documents(f"missed-{i}")
                    _insert_docs(cluster, table, batch)
                    tail.update(batch)
                check_local(majority, initial | fresh | tail)
                assert wait_until(lambda: published() - missed_cut, timeout_s=30), (
                    cluster.debug_logs()
                )
            markers = [v["body"].encode() for v in (initial | fresh | tail).values()]
            markers += [base64.b64encode(marker) for marker in markers]
            if graph:
                markers.extend(
                    _retained_row_markers(
                        {
                            "source": source,
                            "original": destination,
                            "redirect": redirect,
                        }
                    )
                )
            if provider:
                for row in initial.values():
                    if "content" in row:
                        markers.extend(_retained_row_markers(row))
            stores = set()
            stores_per_node = 2 + 4 * shards

            inventory = {}
            original_keys = {}

            def verify_replica(node):
                inventory[node] = []
                replica = cluster.root / f"data-{node}-replicas"
                identity = (replica / "root_identity.checkpoint").read_bytes()
                for role, dirs in _raft_directory_inventory(
                    replica, node, groups, identity
                ):
                    for path, owner in dirs:
                        assert path.stat().st_dev == work.stat().st_dev
                        if role == "WAL" and rotate:
                            # External snapshot payloads have their own wrapped
                            # keys and cannot be cleared by a directory audit.
                            snapshots = path.parent.parent / "snapshots"
                            assert not any(p.is_file() for p in snapshots.rglob("*"))
                        report = _verify_directory_key(
                            binary, path, owner, rings[role], ids[role]
                        )
                        assert report["store_id"] not in stores
                        stores.add(report["store_id"])
                        inventory[node].append((path, owner, role))
                        original_keys[path] = report
                        other = "PRIMARY" if role == "DATA" else "DATA"
                        _verify_directory_key(binary, path, owner, rings[other], None)
                if graph:
                    (graph_group,) = groups
                    primary, owner = _table_directory_stores(
                        replica, graph_group, identity, "raft"
                    )[0]
                    verify_graph_files(binary, primary, owner, rings["PRIMARY"])
                if provider:
                    (group,) = groups
                    primary, owner = _table_directory_stores(
                        replica, group, identity, "raft"
                    )[0]
                    verify_dense_postings(
                        binary, primary, owner, rings["PRIMARY"], "generated"
                    )
                _assert_markers_absent(replica, markers)

            if outage:
                # A working replacement quorum does not release the old
                # disk's key dependencies or reconcile its local voter report.
                verify_replica(outgoing)
                assert len(stores) == stores_per_node
                draining, status = _wait_node_shutdown_phase(
                    cluster, outgoing, "draining", timeout_s=15
                )
                assert draining and draining["safe_to_terminate"] is False, status
                # Reconcile old local voter status only after the incoming
                # majority has committed independently of the failed process.
                for node in after - majority:
                    if transfer:
                        assert node == recipient
                        cluster.process_env[transfer_setting] = str(successor)
                    cluster._start_data_node(nodes[node])
                check_local(after, initial | fresh | tail)
                if transfer:
                    (recipient,) = after - majority
                    cluster.stop_data_node(recipient)
                    replica = cluster.root / f"data-{recipient}-replicas"
                    identity = (replica / "root_identity.checkpoint").read_bytes()
                    ((wal, owner),) = _raft_wal_directories(
                        replica, recipient, groups, identity
                    )
                    payloads = snapshots_for(recipient) - previous_payloads
                    assert payloads, cluster.debug_logs()
                    for payload in payloads:
                        _raft_snapshot_command(
                            binary,
                            payload,
                            owner,
                            rings["WAL"],
                            transfer=successor,
                            scope=scope,
                        )
                        _raft_snapshot_command(
                            binary,
                            payload,
                            owner,
                            rings["WAL"],
                            transfer=original_transfer,
                            scope=scope,
                            reject=True,
                        )
                    cluster._start_data_node(nodes[recipient])
                    check_local(after, initial | fresh | tail)
                    # Finalizing shutdown can reclaim the outgoing group.
                    # Pin every voter disk while that voter is still offline.
                    for node in after:
                        cluster.stop_data_node(node)
                    replica = cluster.root / f"data-{donor}-replicas"
                    identity = (replica / "root_identity.checkpoint").read_bytes()
                    ((_, owner),) = _raft_wal_directories(
                        replica, donor, groups, identity
                    )
                    _raft_snapshot_command(
                        binary,
                        retained,
                        owner,
                        rings["WAL"],
                        transfer=original_transfer,
                        scope=scope,
                    )
                    _raft_snapshot_command(
                        binary,
                        retained,
                        owner,
                        rings["WAL"],
                        transfer=successor,
                        scope=scope,
                        reject=True,
                    )
                    # One fleet decision must include the removed voter too.
                    voters = []
                    historical = {retained}
                    wal_dependencies = set()
                    for node in sorted(nodes):
                        replica = cluster.root / f"data-{node}-replicas"
                        identity = (replica / "root_identity.checkpoint").read_bytes()
                        ((wal, owner),) = _raft_wal_directories(
                            replica, node, groups, identity
                        )
                        voters.append((wal, owner))
                        cuts = set((wal.parent.parent / "snapshots").rglob("*.snap"))
                        wal_dependencies.update(cuts | {wal / "directory.key"})
                        if node == outgoing:
                            historical.update(cuts)
                        elif node == recipient:
                            assert cuts - previous_payloads
                            historical.update(cuts & previous_payloads)
                        else:
                            historical.update(
                                p for p in cuts if (node, p.name) in missed_cut
                            )
                    _audit_snapshot_keys(
                        binary,
                        voters,
                        rings["WAL"],
                        rings["WAL"],
                        retained,
                        rings["DATA_SNAPSHOT"],
                        scope,
                        old_paths=wal_dependencies,
                        historical_paths=historical,
                    )
                    # No active process retains the historical ring in memory.
                    cluster.process_env[transfer_setting] = str(successor)
                    for node in after:
                        cluster._start_data_node(nodes[node])
                    check_local(after, initial | fresh | tail)
                    post = documents("successor")
                    _insert_docs(cluster, table, post)
                    check_local(after, initial | fresh | tail | post)
                    tail.update(post)
                if rotate:
                    # Keep the old disk offline throughout rollover and audit.
                    monkeypatch.syspath_prepend(str(REPO_ROOT / "bench" / "consensus"))
                    monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
                    from rotation_evidence import audit_rotation

                    roles = ("PRIMARY", "DATA", "WAL")
                    previous = {role: rings[role] for role in roles}
                    current = {}
                    rotated = {}
                    for role in roles:
                        ring = work / f"next-{role}.json"
                        ring.touch(mode=0o600)
                        kid = f"next-{role}"
                        ring.write_text(
                            json.dumps(
                                {
                                    "active": kid,
                                    "keys": [{"id": kid, "key": secrets.token_hex(32)}],
                                }
                            )
                        )
                        current[role] = ring
                        cluster.process_env[f"ANTFLY_RAFT_{role}_KEYRING"] = str(ring)

                    def rotate_stopped(node):
                        for path, owner, role in inventory[node]:
                            command = [
                                binary,
                                "storage",
                                "rewrap-directory-primary",
                                path,
                                owner,
                                previous[role],
                                current[role],
                            ]
                            subprocess.run(
                                command, check=True, capture_output=True, timeout=15
                            )
                            envelope = path / "directory.key"
                            updated = envelope.read_bytes()
                            subprocess.run(
                                command, check=True, capture_output=True, timeout=15
                            )
                            assert updated == envelope.read_bytes()
                            report = _verify_directory_key(
                                binary, path, owner, current[role], f"next-{role}"
                            )
                            assert report["store_id"] == original_keys[path]["store_id"]
                            assert report["sha256"] != original_keys[path]["sha256"]
                            _verify_directory_key(
                                binary, path, owner, previous[role], None
                            )
                            rotated[path] = report

                    rows = initial | fresh | tail
                    for node in sorted(after):
                        cluster.stop_data_node(node)
                        verify_replica(node)
                        rotate_stopped(node)
                        # Commit under the other two voters before rejoining.
                        batch = documents(f"rolling-{node}")
                        _insert_docs(cluster, table, batch)
                        rows.update(batch)
                        cluster._start_data_node(nodes[node])
                        check_local(after, rows)
                    assert len(stores) == stores_per_node * 4
                    for node in after:
                        cluster.stop_data_node(node)

                    def audit_stopped(retained_rings, name):
                        return audit_rotation(
                            binary,
                            cluster.root,
                            table,
                            table_id,
                            dict.fromkeys(nodes, previous),
                            dict.fromkeys(after, current),
                            {node: inventory[node] for node in after},
                            [
                                (path, owner, retained_rings[role])
                                for path, owner, role in inventory[outgoing]
                            ],
                            {},
                            credentials={},
                            evidence_name=name,
                            replica_roots={
                                node: cluster.root / f"data-{node}-replicas"
                                for node in nodes
                            },
                        )

                    def recover(reconcile, stage):
                        for node in after:
                            cluster._start_data_node(nodes[node])
                        batch = documents(stage)
                        _insert_docs(cluster, table, batch)
                        rows.update(batch)
                        check_local(after, rows)
                        _assert_docs_readable(
                            cluster, table, rows, consistency="read_index"
                        )
                        samples = [v["body"].encode() for v in rows.values()]
                        samples += [base64.b64encode(value) for value in samples]
                        reopened = {}
                        for node in after:
                            cluster.stop_data_node(node)
                            for path, owner, role in inventory[node]:
                                report = _verify_directory_key(
                                    binary, path, owner, current[role], f"next-{role}"
                                )
                                assert report["sha256"] == rotated[path]["sha256"]
                                reopened[path] = report
                            _assert_markers_absent(
                                cluster.root / f"data-{node}-replicas", samples
                            )
                        reconcile(reopened)

                    # The nine retained envelopes block clearance despite
                    # successful quorum recovery with 27 replacement envelopes.
                    recover(audit_stopped(previous, "retained-old"), "post-rotation")
                    rotate_stopped(outgoing)
                    # Re-audit all four disks. Clearance is limited to these
                    # directory keys, excluding transfer keys and external copies.
                    recover(audit_stopped(current, "retained-new"), "post-retained")
                    for node in after:
                        cluster._start_data_node(nodes[node])
                    check_local(after, rows)
                if transfer:
                    # The retired voter still owns historical material.
                    cluster.process_env[transfer_setting] = str(rings["DATA_SNAPSHOT"])
                # The previous process can already appear drained. Wait for
                # every metadata replica to observe the restarted store's
                # own status before trusting a complete shutdown response.
                previous = {
                    int(store["reporter_incarnation"])
                    for store in cluster.metadata_snapshot()["stores"]
                    if store["node_id"] == outgoing
                }
                cluster._start_data_node(nodes[outgoing])

                def fresh_drain():
                    views = _all_metadata_snapshots(cluster)
                    if not views:
                        return False
                    reporters = set()
                    for view in views:
                        stores = [
                            store
                            for store in view["stores"]
                            if store["node_id"] == outgoing
                        ]
                        if len(stores) != 1:
                            return False
                        store = stores[0]
                        reporter = int(store["reporter_incarnation"])
                        if (
                            not reporter
                            or reporter in previous
                            or not int(store["status_generation"])
                            or store.get("group_statuses")
                            or any(
                                intent["record"]["local_node_id"] == outgoing
                                for intent in view["placement_intents"]
                            )
                        ):
                            return False
                        reporters.add(reporter)
                    return len(reporters) == 1

                assert wait_until(fresh_drain, timeout_s=90), cluster.debug_logs()
                finalize_shutdown()
                assert wait_until(lambda: roster() == expected, timeout_s=60), (
                    cluster.debug_logs()
                )
                check_local(after, initial | fresh | tail)
            if provider:
                check_generated(after if outage else majority)
                assert provider.stats() == provider_cut
            if graph:
                check_edge(after if outage else majority, moved_edge)
            for node in after:
                cluster.stop_data_node(node)
            if provider:
                assert provider.stats() == provider_cut, "shutdown"
            if not rotate:
                for node in after:
                    verify_replica(node)
            assert len(stores) == stores_per_node * (4 if outage else 3)
        finally:
            cluster.stop()
    record_volume_evidence(request)


def _raft_snapshot_command(
    binary,
    path,
    owner,
    old,
    new=None,
    *,
    reject=False,
    limit=None,
    transfer=None,
    scope=None,
    frozen=False,
):
    with path.open("rb") as payload:
        header = payload.read(48)
    assert header[:12] == b"AFRSPAY\0" + (3).to_bytes(4, "little")
    index = int.from_bytes(header[16:24], "little")
    term = int.from_bytes(header[24:32], "little")
    if path.name.startswith("state-"):
        assert path.name == f"state-{index}-{term}.snap"
    operation = "verify-raft-snapshot" if new is None else "rewrap-raft-snapshot"
    keys = [old] if new is None else [old, new]
    command = [binary, "storage", operation, path, owner, *keys, str(index), str(term)]
    if transfer is not None:
        command.extend(["--transfer-keyring", transfer, "--transfer-scope", scope])
    if limit is not None:
        command.extend(["--max-input-bytes", str(limit)])
    result = subprocess.run(
        command,
        timeout=15,
        capture_output=True,
        check=False,
    )
    if reject:
        assert result.returncode > 0, (operation, path, result.stderr)
        return None
    assert result.returncode == 0, (operation, path, result.stderr)
    report = json.loads(result.stdout)
    with path.open("rb") as payload:
        assert report["sha256"] == hashlib.file_digest(payload, "sha256").hexdigest()
    assert report["size_bytes"] == path.stat().st_size
    assert report["index"] == index and report["term"] == term
    assert report["owner"] == owner
    if transfer is not None:
        key_id = json.loads(transfer.read_text())["active"]
        assert report["transfer_scope"] == scope
        assert report["payload_key_id"] == key_id
        manifest_len = int.from_bytes(header[40:48], "little")
        assert report["witness_key_id"] == (key_id if manifest_len else None)
        assert report["primary_key_id"] == key_id
        assert report["frozen_key_id"] == (key_id if frozen else None)
        dependencies = report["transfer_dependencies"]
        assert (dependencies["frozen"] is not None) == frozen
        assert (dependencies["witness"] is not None) == bool(manifest_len)
        for role, evidence in dependencies.items():
            if evidence is not None:
                assert evidence["role"] == f"raft_transfer_{role}"
                assert evidence["key_reference"] == report[f"{role}_key_id"]
        suites = report["transfer_ciphers"]
        assert (suites["frozen"] is not None) == frozen
        if frozen:
            history = suites["frozen"]
            assert history["runs"] == history["aes256_gcm_runs"] > 0
            assert dependencies["frozen"]["member"] == (
                f"raft/native/{scope}/group-{owner.rsplit('/', 2)[-2]}/index-{index}/frozen"
            )
        assert (suites["witness"] is not None) == bool(manifest_len)
        assert suites["payload"]["cipher"] == "aes256-gcm"
        assert suites["payload"]["envelope_cipher"] == "aes256-gcm"
        primary = suites["primary"]
        assert primary["runs"] == primary["aes256_gcm_runs"]
    else:
        assert "transfer_ciphers" not in report
        assert "transfer_dependencies" not in report
        assert "transfer_materialization" not in report
    return report


def _raft_snapshot_frames(path):
    with path.open("rb") as payload:
        payload.seek(12)
        offset = int.from_bytes(payload.read(4), "little")
        assert 0 < offset < path.stat().st_size
        payload.seek(offset)
        return hashlib.file_digest(payload, "sha256").digest()


def _audit_snapshot_keys(
    binary,
    voters,
    old,
    new,
    reference,
    transfer,
    scope,
    *,
    old_paths,
    historical_paths=None,
    snapshot_rotation=False,
):
    roots = [wal.parent.parent for wal, _ in voters]
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/collect_raft_snapshot_inventory.py",
            *(
                arg
                for wal, owner in voters
                for arg in ("--voter", wal.parent.parent, owner, scope)
            ),
        ],
        capture_output=True,
        timeout=45,
    )
    assert result.returncode == 0, result.stderr
    copies = json.loads(result.stdout)["copies"]
    refs = {Path(row["path"]): row["ref"] for row in copies}
    assert len(refs) == len(copies)
    # Snapshot envelopes are independent. A WAL marker or index uses its
    # directory's key even when the historical snapshot key has changed.
    for row in copies:
        source = Path(row.get("envelope", row["path"]))
        row["recovery_profile"] = "old" if source in old_paths else "new"
    inventory = new.parent / "snapshot-inventory.json"
    profiles = new.parent / "snapshot-profiles.json"
    profiles.write_text(
        json.dumps({"old": {"keyring": str(old)}, "new": {"keyring": str(new)}})
    )

    def audit(selected, expected, retiring="test", *, ciphers=()):
        inventory.write_text(json.dumps({"version": 1, "copies": selected}))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
                inventory,
                "--antfly",
                binary,
                "--keyring-profiles",
                profiles,
                *(arg for root in roots for arg in ("--directory-envelope-root", root)),
                "--require-key-descriptors",
                "--snapshot-transfer-keyring",
                transfer,
                *(["--retiring-key", retiring] if retiring else []),
                *(
                    arg
                    for suite in ciphers
                    for arg in ("--retiring-archive-cipher", suite)
                ),
            ],
            check=False,
            capture_output=True,
            timeout=45,
        )
        assert result.returncode == expected, (result.stderr, result.stdout)
        return json.loads(result.stdout)

    if reference is not None and reference in old_paths:
        incomplete = audit([c for c in copies if c["path"] != str(reference)], 2)
        assert any(
            row["status"] == "unverified"
            for row in incomplete["directory_envelope_coverage"]
        )
        # One snapshot copy and a directory envelope cannot substitute
        # for the current control on the same retained WAL.
        head = voters[0][0] / "wal/index"
        incomplete = audit([c for c in copies if Path(c["path"]) != head], 2)
        assert [
            row["path"]
            for row in incomplete["directory_envelope_coverage"]
            if row.get("reason") == "incomplete_replica_wal_controls"
        ] == [str(roots[0])]
    expected = 1 if old_paths else 0
    report = audit(copies, expected)
    assert {
        Path(row["path"]): row["status"]
        for row in report["directory_envelope_coverage"]
    } == dict.fromkeys(roots, "verified")
    required = {c["ref"] for c in report["copies"] if c["status"] == "requires_key"}
    _assert_replica_wal_controls(copies, report)
    assert required == {refs[path] for path in old_paths} | {
        row["ref"]
        for row in copies
        if row["format"] == "directory_manifest_artifact"
        and Path(row["envelope"]) in old_paths
    }

    _check_voter_fleet(
        inventory, roots, report, ["test"], expected, transfer_scope=scope
    )

    if snapshot_rotation:
        _check_voter_fleet(
            inventory,
            roots,
            report,
            ["test"],
            2,
            transfer_scope=scope,
            snapshot_rotation=True,
        )

    # Audit the WAL and snapshot frames independently after rewrapping.
    algorithms = ("aes256-gcm",)
    segments = []
    for envelope in copies:
        if envelope["format"] != "directory_key":
            continue
        wal = Path(envelope["path"]).parent
        logs = sorted((wal / "wal").glob("*.log"))
        assert logs, wal
        for path in logs:
            with path.open("rb") as payload:
                digest = hashlib.file_digest(payload, "sha256").hexdigest()
            segments.append(
                {
                    **envelope,
                    "format": "directory_wal_segment",
                    "ref": f"{envelope['ref']}/wal/{path.name}",
                    "path": str(path),
                    "sha256": digest,
                    "lane": "main",
                    "segment": int(path.stem),
                    "envelope": envelope["path"],
                    "envelope_sha256": envelope["sha256"],
                }
            )
    segment_envelopes = {
        segment["ref"]: segment["envelope_sha256"] for segment in segments
    }
    assert len(segment_envelopes) == len(segments)
    cipher_report = audit(copies + segments, 1, None, ciphers=algorithms)
    for row in cipher_report["copies"]:
        assert row["status"] == "uses_retiring_archive_cipher", row
        expected_envelope = "aes256-gcm"
        assert row["envelope_cipher"] == expected_envelope
        required_suites = {expected_envelope}
        if row["format"] == "directory_key":
            assert row["cipher_scope_complete"] is False
        elif row["format"] == "directory_manifest_artifact":
            assert row["manifest_cipher_counts"] == {"aes256-gcm": 0}
        elif row["format"] == "directory_wal_segment":
            assert "cipher_scope_complete" not in row
            assert row["envelope_sha256"] == segment_envelopes[row["ref"]]
            counts = row["wal_cipher_counts"]
            required_suites.update(suite for suite, count in counts.items() if count)
        else:
            assert row["cipher_scope_complete"] is True
            suites = row["transfer_ciphers"]
            required_suites.update((row["cipher"], *suites["payload"].values()))
            if suites["witness"]:
                required_suites.add(suites["witness"])
            for role in ("primary", "frozen"):
                store = suites[role]
                if store:
                    required_suites.update(
                        (store["envelope_cipher"], store["manifest_cipher"])
                    )
                    assert store["aes256_gcm_runs"] == store["runs"]
        assert required_suites == {"aes256-gcm"}
        assert row["matched_archive_ciphers"] == sorted(required_suites)

    # The WAL wrapper and transfer keys can rotate independently.
    # Use the cuts observed before rollover to predict the exact dependencies.
    snapshots = {c["ref"] for c in copies if c["format"] == "raft_snapshot"}
    assert snapshots
    historical = (
        snapshots
        if historical_paths is None
        else {refs[path] for path in historical_paths}
    )
    assert historical <= snapshots
    for key_id, dependencies in (
        ("initial-transfer", historical),
        ("next-transfer", snapshots - historical),
    ):
        expected = int(bool(dependencies))
        report = audit(copies, expected, key_id)
        required = {c["ref"] for c in report["copies"] if c["status"] == "requires_key"}
        assert required == dependencies
        _check_voter_fleet(
            inventory,
            roots,
            report,
            [key_id],
            expected,
            transfer_scope=scope,
            snapshot_rotation=snapshot_rotation,
        )


def _check_voter_fleet(
    inventory,
    roots,
    report,
    retiring,
    expected,
    *,
    transfer_scope=None,
    lost_scope=None,
    rotated=False,
    rotation_pins=(),
    snapshot_rotation=False,
):
    # Verify that the independently pinned inventory and receipt set yield
    # the same retirement decision when consumed by the fleet verifier.
    audit_file = inventory.parent / f"{inventory.stem}-audit.json"
    audit_file.write_text(json.dumps(report))
    plan = inventory.parent / f"{inventory.stem}-plan.json"
    rotations = list(rotation_pins)
    if snapshot_rotation:
        approved = inventory.parent / "snapshot-plan.json"
        completed = inventory.parent / "snapshot-completion.json"
        snapshot_pin = dict(
            root=str(roots[0]),
            plan=approved.name,
            plan_sha256=file_sha256(approved).hex(),
            completion=completed.name,
            completion_sha256=file_sha256(completed).hex(),
        )
    if rotation_pins:
        rotated = True
    elif rotated:
        for root in roots:
            if root.name != "api-transaction-sessions":
                continue
            replica = root.parent
            approved = inventory.parent / f"rotation-{replica.name}.json"
            completed = inventory.parent / f"rotation-{replica.name}-completed.json"
            rotations.append(
                dict(
                    root=str(replica),
                    plan=approved.name,
                    plan_sha256=file_sha256(approved).hex(),
                    completion=completed.name,
                    completion_sha256=file_sha256(completed).hex(),
                )
            )
        assert rotations
    plan.write_text(
        json.dumps(
            {
                "version": 3,
                "require_audit_pins": True,
                "not_before": report["started_at"],
                "valid_until": (datetime.now(UTC) + timedelta(minutes=5)).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "fleet_retiring_keys": retiring,
                "scopes": [
                    {
                        "id": "voter",
                        "audit": "retained-backup-keys",
                        **({"voter_rotations": rotations} if rotated else {}),
                        **(
                            {"raft_snapshot_rotations": [snapshot_pin]}
                            if snapshot_rotation
                            else {}
                        ),
                        "key_dependency_version": 1,
                        **(
                            {"raft_snapshot_transfer_scopes": [transfer_scope]}
                            if transfer_scope
                            else {}
                        ),
                        "scope": {
                            "repository_roots": [],
                            "directory_envelope_roots": list(map(str, roots)),
                        },
                        "inventory": inventory.name,
                        "inventory_sha256": hashlib.sha256(
                            inventory.read_bytes()
                        ).hexdigest(),
                        "report_sha256": file_sha256(audit_file).hex(),
                        "report": audit_file.name,
                        "retiring_keys": retiring,
                        "retiring_archive_ciphers": [],
                    }
                ],
            }
        )
    )
    fleet = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
            plan,
            "--dependency-manifest",
        ],
        check=False,
        capture_output=True,
        timeout=30,
    )
    assert fleet.returncode == expected, (fleet.stderr, fleet.stdout)
    if snapshot_rotation and expected == 2:
        blocked = json.loads(fleet.stdout)
        assert (
            "dependency_manifest" not in blocked
            and blocked["fleet"]["unverified_scopes"] == []
        )
        assert "cold voter recovery" in blocked["fleet"]["voter_recovery"]["reason"]
        return
    if rotated and expected == 2:
        blocked = json.loads(fleet.stdout)
        assert (
            blocked["status"] == "unverified" and "dependency_manifest" not in blocked
        )
        assert blocked["fleet"]["unverified_scopes"] == []
        assert "cold voter recovery" in blocked["fleet"]["voter_recovery"]["reason"]
        expected_refs = {key: set() for key in retiring}
        for row in report["copies"]:
            if row["status"] == "requires_key":
                expected_refs[row["wrapping_key_id"]].add(row["ref"])
        assert {
            key["key"]: {dep["ref"] for dep in key["dependencies"]}
            for key in blocked["fleet"]["keys"]
        } == expected_refs
        return plan
    dependencies = json.loads(fleet.stdout)["dependency_manifest"]
    assert dependencies["plan_sha256"] == hashlib.sha256(plan.read_bytes()).hexdigest()
    (scope,) = dependencies["scopes"]
    assert (
        scope["inventory_sha256"] == hashlib.sha256(inventory.read_bytes()).hexdigest()
    )
    assert scope["report_sha256"] == hashlib.sha256(audit_file.read_bytes()).hexdigest()
    if snapshot_rotation:
        (rotation,) = scope["raft_snapshot_rotations"]
        assert rotation["plan_sha256"] == snapshot_pin["plan_sha256"]
        assert rotation["predecessors"] == ["test"]
        assert set(rotation["snapshots"]) == {
            row["ref"] for row in report["copies"] if row["format"] == "raft_snapshot"
        }
    if rotated:
        assert {r["plan_sha256"] for r in scope["voter_rotations"]} == {
            r["plan_sha256"] for r in rotations
        }
        # Even an otherwise valid inventory cannot stand in for the
        # independently approved, resumable rotation of every voter.
        stale = json.loads(plan.read_bytes())
        stale["scopes"][0]["voter_rotations"][0]["completion_sha256"] = "0" * 64
        stale_path = inventory.parent / "stale-rotation.json"
        stale_path.write_text(json.dumps(stale))
        rejected = subprocess.run(
            [*fleet.args[:3], stale_path, "--dependency-manifest"],
            capture_output=True,
            timeout=30,
        )
        assert rejected.returncode == 2, rejected.stderr
        incomplete = json.loads(rejected.stdout)
        assert incomplete["status"] == "unverified"
        assert "dependency_manifest" not in incomplete
        assert incomplete["fleet"]["unverified_scopes"] == ["voter"]
        assert all(key["dependencies"] for key in incomplete["fleet"]["keys"])
    if lost_scope is not None:
        # The live inventory can account for every new envelope and still
        # lack authority to retire either key across the whole fleet.
        started, lost = lost_scope
        combined = json.loads(plan.read_bytes())
        combined["not_before"] = min(started, combined["not_before"])
        combined["fleet_retiring_keys"].extend(lost["retiring_keys"])
        combined["scopes"].append(lost)
        combined_path = inventory.parent / "including-lost-voter.json"
        combined_path.write_text(json.dumps(combined))
        blocked = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
                combined_path,
                "--dependency-manifest",
            ],
            capture_output=True,
            timeout=30,
        )
        assert blocked.returncode == 2, blocked.stderr
        outcome = json.loads(blocked.stdout)
        assert (
            outcome["status"] == "unverified" and "dependency_manifest" not in outcome
        )
        assert outcome["fleet"]["unverified_scopes"] == ["lost"]
        decisions = {item["key"]: item for item in outcome["fleet"]["keys"]}
        assert set(decisions) == set(combined["fleet_retiring_keys"])
        assert all(item["status"] == "unverified" for item in decisions.values())
        assert decisions["replacement"]["dependencies"]
    return dependencies


def _planned_snapshot_rotation(
    binary, directory, owner, old, new, transfer, scope, reference
):
    command = [
        sys.executable,
        "-B",
        REPO_ROOT.parent / "scripts/rewrap_stopped_raft_snapshots.py",
        "--antfly",
        binary,
        "--root",
        directory.parent,
        "--owner",
        owner,
        "--wal",
        old,
        new,
        "--transfer-keyring",
        transfer,
        "--transfer-scope",
        scope,
    ]

    def invoke(*args, reject=False):
        result = subprocess.run([*command, *args], capture_output=True, timeout=60)
        if reject:
            assert result.returncode > 0, result.stdout
            return
        assert result.returncode == 0, result.stderr
        return result.stdout

    historical = reference.with_name(f"{secrets.token_hex(32)}.snap")
    historical.hardlink_to(reference)
    plan = new.parent / "snapshot-plan.json"
    plan.write_bytes(invoke())
    original = json.loads(plan.read_bytes())
    pin = [
        "--plan",
        plan,
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
    ]
    extra = reference.with_name(f"{secrets.token_hex(32)}.snap")
    extra.hardlink_to(reference)
    try:
        invoke(*pin, "--advance", reject=True)
    finally:
        extra.unlink()
    pending = original["pending"]
    assert len(pending) >= 3
    assert json.loads(invoke(*pin))["pending"] == pending
    while pending:
        progress = json.loads(invoke(*pin, "--advance", "--batch-size", "2"))
        assert progress["pending"] == pending[2:]
        # A fresh process can recover even if the caller lost its last receipt.
        assert json.loads(invoke(*pin)) == progress
        pending = progress["pending"]
    assert json.loads(invoke(*pin, "--advance")) == progress
    for ref, receipt in progress["snapshots"].items():
        assert receipt["wrapping_key_id"] == progress["rings"]["successor"]["id"]
        assert (
            receipt["transfer_dependencies"]
            == original["snapshots"][ref]["transfer_dependencies"]
        )
    (new.parent / "snapshot-completion.json").write_text(json.dumps(progress))
    return historical


def _rotate_raft_snapshots(
    binary, directory, owner, old, new, next_id, transfer, scope, *, planned=False
):
    active = sorted(directory.glob("state-*.snap"))
    assert active
    retained = directory / "retained"
    retained.mkdir(exist_ok=True)
    for target in (None, new):
        _raft_snapshot_command(
            binary,
            active[0],
            owner,
            old,
            target,
            reject=True,
            limit=active[0].stat().st_size - 1,
        )
    # A body failure must not result in a new authenticated header, even
    # when the existing header itself authenticates with the correct key.
    corrupt = retained / f"{secrets.token_hex(32)}.snap"
    shutil.copyfile(active[0], corrupt)
    with corrupt.open("r+b") as file:
        file.seek(-1, os.SEEK_END)
        changed = file.read(1)[0] ^ 1
        file.seek(-1, os.SEEK_END)
        file.write(bytes([changed]))
        file.seek(0)
        damaged = hashlib.file_digest(file, "sha256").digest()
    _raft_snapshot_command(binary, corrupt, owner, old, new, reject=True)
    with corrupt.open("rb") as file:
        assert hashlib.file_digest(file, "sha256").digest() == damaged
    corrupt.unlink()

    # Retention takes a hard link. Replacing the current path must leave
    # that reference independently readable until its own key is rotated.
    reference = retained / f"{secrets.token_hex(32)}.snap"
    reference.hardlink_to(active[0])
    if planned:
        historical = _planned_snapshot_rotation(
            binary, directory, owner, old, new, transfer, scope, reference
        )
        return reference, historical
    wrong = new.parent / "wrong-wal.json"
    wrong.touch(mode=0o600)
    wrong.write_text(
        json.dumps(
            {"active": next_id, "keys": [{"id": next_id, "key": secrets.token_hex(32)}]}
        )
    )
    for path in [*active, *sorted(set(retained.glob("*.snap")) - {reference})]:
        inspect = partial(
            _raft_snapshot_command, binary, path, owner, transfer=transfer, scope=scope
        )
        before = inspect(old, limit=path.stat().st_size)
        assert before["wrapping_key_id"] == "test"
        frames = _raft_snapshot_frames(path)
        _raft_snapshot_command(binary, path, owner + "0", old, new, reject=True)
        rotated = inspect(old, new)
        after = inspect(new)
        assert rotated == dict(after, changed=True)
        for field in (
            "transfer_scope",
            "transfer_dependencies",
            "transfer_materialization",
            "transfer_ciphers",
        ):
            assert rotated[field] == before[field]
        assert after["wrapping_key_id"] == next_id
        assert after["digest"] == before["digest"]
        assert after["sha256"] != before["sha256"]
        assert _raft_snapshot_frames(path) == frames
        assert after["ciphertext_digest"] == before["ciphertext_digest"] == frames.hex()
        _raft_snapshot_command(binary, path, owner, old, reject=True)
        # A reused key ID alone cannot authorize an idempotent retry.
        _raft_snapshot_command(binary, path, owner, old, wrong, reject=True)
        # A completed WAL rewrap must still verify the caller's transfer on retry.
        _raft_snapshot_command(
            binary,
            path,
            owner,
            old,
            new,
            transfer=transfer,
            scope=secrets.token_hex(16),
            reject=True,
        )
        assert inspect(old, new) == after
        assert not _raft_snapshot_command(binary, path, owner, old, new)["changed"]
        assert (
            _raft_snapshot_command(binary, path, owner, new)["sha256"]
            == after["sha256"]
        )
        if path == active[0]:
            assert (
                _raft_snapshot_command(binary, reference, owner, old)["sha256"]
                == before["sha256"]
            )
            _raft_snapshot_command(binary, reference, owner, new, reject=True)
    return reference, None


def _advance_frozen_checkpoint(db, amount):
    """Retry one refused compaction setup write, only outside a transaction."""
    psycopg = pytest.importorskip("psycopg")
    idle = psycopg.pq.TransactionStatus.IDLE
    assert db.autocommit and db.info.transaction_status == idle
    statement = f"UPDATE frozen_transfer SET amount = {amount} WHERE id = 1"
    try:
        result = db.execute(statement)
    except psycopg.errors.SystemError as exc:
        if (
            db.info.transaction_status != idle
            or exc.sqlstate != "58000"
            or exc.diag.message_primary
            != "The statement failed before it committed; it was not applied. It is safe to retry; if the failure repeats, contact the operator."
            or not isinstance(
                detail := json.loads(exc.diag.message_detail or "{}"), dict
            )
            or detail.keys() != {"retryable"}
            or detail["retryable"] is not True
        ):
            raise
        time.sleep(0.25)
        result = db.execute(statement)
    assert result.rowcount == 1


@pytest.mark.parametrize(
    "case",
    ["refused", "repeated", "uncertain", "active", "receipt", "other", "not_retryable"],
)
def test_frozen_checkpoint_setup_requires_explicit_nonapplication(monkeypatch, case):
    from types import SimpleNamespace
    from unittest.mock import Mock

    psycopg = pytest.importorskip("psycopg")
    state = psycopg.pq.TransactionStatus
    info = SimpleNamespace(transaction_status=state.IDLE)
    message = "The statement failed before it committed; it was not applied. It is safe to retry; if the failure repeats, contact the operator."
    detail = dict(retryable=case != "not_retryable")
    if case == "receipt":
        detail["transaction_id"] = "a" * 32

    class Refused(psycopg.errors.SystemError):
        diag = SimpleNamespace(
            message_primary=message if case != "other" else "other failure",
            message_detail=json.dumps(detail),
        )

    def update(statement):
        if case == "active":
            info.transaction_status = state.INTRANS
        if case == "uncertain":
            raise psycopg.errors.StatementCompletionUnknown()
        if db.execute.call_count == 1 or case == "repeated":
            raise Refused()
        return SimpleNamespace(rowcount=1)

    db = SimpleNamespace(autocommit=True, info=info, execute=Mock(side_effect=update))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    if case == "refused":
        _advance_frozen_checkpoint(db, 54)
    else:
        with pytest.raises(
            psycopg.errors.StatementCompletionUnknown
            if case == "uncertain"
            else Refused
        ):
            _advance_frozen_checkpoint(db, 54)
    assert db.execute.call_count == (2 if case in ("refused", "repeated") else 1)
    assert all(call == db.execute.call_args for call in db.execute.call_args_list)


_FROZEN_ADMISSION = (
    "A consistent SQL statement read is temporarily unavailable. "
    "Retry the complete statement after a bounded delay."
)


def _begin_frozen_transfer(cluster, db):
    """A new voter can still be admitting the table after the first SELECT."""
    psycopg = pytest.importorskip("psycopg")
    state = psycopg.pq.TransactionStatus
    assert db.autocommit and db.info.transaction_status == state.IDLE
    for attempt in range(3):
        db.execute("BEGIN")
        try:
            db.execute("TRUNCATE frozen_transfer")
            return
        except psycopg.errors.TooManyConnections as exc:
            # Only the first statement can be retried, before COPY. Require
            # an explicit admission refusal and a confirmed abort of the
            # entire empty transaction. Never repeat an uncertain import.
            detail = json.loads(exc.diag.message_detail or "{}")
            if (
                attempt == 2
                or exc.sqlstate != "53300"
                or exc.diag.message_primary != _FROZEN_ADMISSION
                or not isinstance(detail, dict)
                or detail.keys() != {"retryable"}
                or detail["retryable"] is not True
                or db.info.transaction_status not in (state.INTRANS, state.INERROR)
            ):
                raise
            _finish_transaction_once(cluster, db, "ROLLBACK")
            assert db.info.transaction_status == state.IDLE
            time.sleep(0.25 * (attempt + 1))


@pytest.mark.parametrize(
    "case", ["admitted", "persistent", "uncertain", "other", "receipt", "rollback"]
)
def test_frozen_transfer_restarts_only_after_confirmed_abort(monkeypatch, case):
    from types import SimpleNamespace

    psycopg = pytest.importorskip("psycopg")
    state = psycopg.pq.TransactionStatus
    detail = {"retryable": True}
    if case == "receipt":
        detail["transaction_id"] = "a" * 32

    class Refused(psycopg.errors.TooManyConnections):
        diag = SimpleNamespace(
            message_primary="other" if case == "other" else _FROZEN_ADMISSION,
            message_detail=json.dumps(detail),
        )

    calls = []
    info = SimpleNamespace(transaction_status=state.IDLE)

    def execute(statement):
        calls.append(statement)
        if statement == "BEGIN":
            assert info.transaction_status == state.IDLE
            info.transaction_status = state.INTRANS
        elif statement == "ROLLBACK":
            if case == "rollback":
                raise psycopg.OperationalError()
            info.transaction_status = state.IDLE
        else:
            assert statement == "TRUNCATE frozen_transfer"
            if case == "uncertain":
                raise psycopg.errors.StatementCompletionUnknown()
            if len(calls) == 2 or case == "persistent":
                info.transaction_status = state.INERROR
                raise Refused()

    monkeypatch.setattr(time, "sleep", lambda _: None)
    db = SimpleNamespace(autocommit=True, info=info, execute=execute)
    start = ["BEGIN", "TRUNCATE frozen_transfer"]
    abort = start + ["ROLLBACK"]
    if case == "admitted":
        _begin_frozen_transfer(None, db)
        assert info.transaction_status == state.INTRANS
        assert calls == abort + start
    else:
        with pytest.raises(psycopg.Error):
            _begin_frozen_transfer(None, db)
        if case == "persistent":
            assert calls == abort * 2 + start
        else:
            assert calls == (abort if case == "rollback" else start)


def _commit_frozen_once(cluster, db):
    _finish_transaction_once(cluster, db, "COMMIT")


def _finish_transaction_once(cluster, db, statement):
    """Resolve a lost terminal reply without submitting another statement."""
    psycopg = pytest.importorskip("psycopg")
    expected = {"COMMIT": "committed", "ROLLBACK": "aborted"}[statement]
    try:
        db.execute(statement)
        if statement == "ROLLBACK":
            assert db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        return
    except psycopg.errors.StatementCompletionUnknown as exc:
        detail = json.loads(exc.diag.message_detail or "{}")
        tx = detail.get("transaction_id")
        if (
            not isinstance(tx, str)
            or not re.fullmatch("[0-9a-f]{32}", tx)
            or detail.get("retryable") is not False
        ):
            raise

    _observe_transaction_decision(
        cluster, cluster.pgwire_ports.index(db.info.port), tx, expected
    )


def _observe_committed_transaction(cluster, original, tx):
    return _observe_transaction_decision(cluster, original, tx, "committed")


def _observe_transaction_decision(cluster, original, tx, expected):
    """Follow metadata ownership using only the original durable receipt."""
    assert re.fullmatch("[0-9a-f]{32}", tx)
    assert expected in ("aborted", "committed")
    observations = {}

    def decided():
        if cluster.backend == "quepaxa":
            current = cluster.quepaxa_metadata_work_owner_once()
        else:
            leader = cluster.metadata_leader_id_once(request_timeout_s=1)
            current = None if leader is None else leader - 1
        observer = original if current is None else current
        base = cluster.metadata_public_urls[observer]
        try:
            response = requests.get(
                f"{base}/transactions/{tx}/status", timeout=5, allow_redirects=False
            )
        except (requests.ConnectionError, requests.Timeout):
            observations[observer] = "unavailable"
            return False
        if response.status_code in (404, 503) or _is_metadata_not_leader_response(
            response
        ):
            observations[observer] = response.status_code
            return False
        assert response.status_code == 200, response.status_code
        receipt = response.json()
        assert receipt["transaction_id"] == tx
        assert receipt["durable"] is True
        state = receipt["disposition"]
        observations[observer] = state
        if state == "outcome_unknown" or (
            expected == "committed" and state == "committed_pending"
        ):
            return False
        assert state == expected, state
        return receipt

    receipt = wait_until(decided, timeout_s=30)
    assert receipt, observations
    return receipt


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("statement", ["COMMIT", "ROLLBACK"])
@pytest.mark.parametrize(
    "outcome",
    [
        "committed",
        "aborted",
        "wrong_id",
        "volatile",
        "missing_id",
        "unresolved",
        "active",
    ],
)
def test_frozen_commit_observes_only_original_decision(
    monkeypatch, backend, statement, outcome
):
    from types import SimpleNamespace
    from unittest.mock import Mock

    psycopg = pytest.importorskip("psycopg")
    tx = "a" * 32
    detail = dict(
        transaction_id=tx if outcome != "missing_id" else None, retryable=False
    )

    class Unknown(psycopg.errors.StatementCompletionUnknown):
        diag = SimpleNamespace(message_detail=json.dumps(detail))

    db = SimpleNamespace(
        info=SimpleNamespace(port=1001), execute=Mock(side_effect=Unknown())
    )
    cluster = SimpleNamespace(
        backend=backend,
        pgwire_ports=[1001, 1002],
        metadata_public_urls=["http://original", "http://successor"],
        quepaxa_metadata_work_owner_once=Mock(side_effect=[None, 0, 1, 1]),
        metadata_leader_id_once=Mock(side_effect=[None, 1, 2, 2]),
    )

    def response(state, *, final=False):
        receipt = dict(
            transaction_id="b" * 32 if final and outcome == "wrong_id" else tx,
            durable=not (final and outcome == "volatile"),
            disposition=state,
        )
        return SimpleNamespace(status_code=200, headers={}, json=lambda: receipt)

    expected = "committed" if statement == "COMMIT" else "aborted"
    end = {"unresolved": "outcome_unknown"}.get(outcome, outcome)
    if outcome in {"wrong_id", "volatile"}:
        end = expected
    get = Mock(
        side_effect=[
            SimpleNamespace(status_code=404),
            response("outcome_unknown"),
            response(
                "committed_pending" if statement == "COMMIT" else "outcome_unknown"
            ),
            response(end, final=True),
        ]
    )
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setitem(
        globals(), "wait_until", lambda probe, **kwargs: any(probe() for _ in range(4))
    )
    if outcome == expected:
        _finish_transaction_once(cluster, db, statement)
    elif outcome == "missing_id":
        with pytest.raises(Unknown):
            _finish_transaction_once(cluster, db, statement)
    else:
        with pytest.raises(AssertionError):
            _finish_transaction_once(cluster, db, statement)
    db.execute.assert_called_once_with(statement)
    hosts = (
        []
        if outcome == "missing_id"
        else ["original", "original", "successor", "successor"]
    )
    assert [call.args[0] for call in get.call_args_list] == [
        f"http://{host}/transactions/{tx}/status" for host in hosts
    ]


def _disconnect_before_command_complete(db):
    """End a dedicated loopback client at the transaction notice boundary."""
    psycopg = pytest.importorskip("psycopg")
    assert db.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
    assert db.info.host == "127.0.0.1"
    # This fixture uses plaintext loopback pgwire on a disposable local cluster.
    # Read exact frames to avoid libpq consuming CommandComplete in the same read.
    with socket.fromfd(db.fileno(), socket.AF_INET, socket.SOCK_STREAM) as client:
        client.settimeout(45)

        def read_exact(size):
            data = bytearray()
            while len(data) < size:
                block = client.recv(size - len(data))
                assert block, "connection closed before the transaction ID arrived"
                data.extend(block)
            return bytes(data)

        try:
            query = b"COMMIT\x00"
            client.sendall(b"Q" + struct.pack("!I", 4 + len(query)) + query)
            for _ in range(32):
                tag, size = struct.unpack("!cI", read_exact(5))
                assert 4 <= size <= 65536
                assert tag in (b"N", b"E", b"S"), ("missing transaction notice", tag)
                payload = read_exact(size - 4)
                if tag == b"S":
                    continue
                fields = {
                    field[:1]: field[1:] for field in payload.split(b"\x00") if field
                }
                code = fields.get(b"C")
                if tag == b"E":
                    assert code == b"40003", code
                elif code != b"01000":
                    continue
                detail = json.loads(fields.get(b"D", b"{}"))
                if "transaction_id" not in detail:
                    continue
                tx = detail["transaction_id"]
                assert re.fullmatch("[0-9a-f]{32}", tx)
                assert detail["retryable"] is False
                return tx
            pytest.fail("no transaction identity in commit diagnostics")
        finally:
            client.shutdown(socket.SHUT_RDWR)
            db.close()


@e2e_resource("antfly_process")
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_encrypted_commit_disconnect_cold_receipt(monkeypatch, request, backend):
    """Lose CommandComplete, crash all issuers, then resolve without replay."""
    from encrypted_volumes import encrypted_image

    if backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1":
        pytest.skip("set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image(f"{backend}-lost-commit") as work:
        if backend == "raft":
            cluster, rings = _encrypted_frozen_cluster(binary, monkeypatch, work)
        else:
            rings = _quepaxa_session_keys(monkeypatch, work)
            cluster = MetadataPgwireRecoveryCluster(
                binary, backend=backend, root_parent=work
            )
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            marker = secrets.token_hex(32)
            db = cluster.connect()
            try:
                create = "CREATE TABLE lost_commit (id BIGINT PRIMARY KEY, amount BIGINT, note TEXT)"
                if backend == "quepaxa":
                    _create_quepaxa_relation(cluster, db, create)
                else:
                    db.execute(create)
                issuer = cluster.pgwire_ports.index(db.info.port)
                if backend == "raft":
                    incarnation = _check_response(
                        cluster.metadata_snapshot_response(issuer, request_timeout_s=5)
                    )["status"]["metadata_incarnation"]
                db.execute("BEGIN")
                db.execute("TRUNCATE lost_commit")
                with db.cursor().copy(
                    "COPY lost_commit FROM STDIN WITH (FORMAT CSV, FREEZE)"
                ) as stream:
                    stream.write(f"1,52,{marker}\n")
                assert (
                    db.execute(
                        "UPDATE lost_commit SET amount = amount + 1 WHERE id = 1"
                    ).rowcount
                    == 1
                )
                tx = _disconnect_before_command_complete(db)
            finally:
                db.close()

            check_reopened = None

            def inspect():
                nonlocal check_reopened
                monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
                import collect_quepaxa_catalog_inventory as quepaxa_catalog
                import collect_raft_catalog_inventory as raft_catalog
                from recovery.quepaxa import catalog_targets
                from recovery.replica_directories import raft_catalog_targets

                members = [1, 2, 3]
                profiles = ("metadata",) if backend == "raft" else ("wal", "metadata")
                voters = [
                    (str(node), cluster.root / f"metadata-{node}-replicas", *profiles)
                    for node in members
                ]
                manifest = (
                    raft_catalog.collect(members, voters)
                    if backend == "raft"
                    else quepaxa_catalog.collect(
                        cluster.catalog_incarnation, members, voters
                    )
                )
                envelopes = {
                    Path(row["path"]): row
                    for row in manifest["copies"]
                    if row["format"] == "directory_key"
                }
                assert len(envelopes) == 6
                identities = set()
                for node in range(1, 4):
                    root = cluster.root / f"metadata-{node}-replicas"
                    _assert_markers_absent(root, [marker.encode()])
                    targets = (
                        raft_catalog_targets(node)
                        if backend == "raft"
                        else catalog_targets(
                            node, cluster.catalog_incarnation.encode().hex()
                        )
                    )
                    assert set(root.rglob("directory.key")) == {
                        root / target.path / "directory.key" for target in targets
                    }
                    for target in targets:
                        role = target.role.upper()
                        receipt = _verify_directory_key(
                            binary, root / target.path, target.owner, rings[role], role
                        )
                        row = envelopes.pop(root / target.path / "directory.key")
                        assert row["owner"] == target.owner
                        assert row["sha256"] == receipt["sha256"]
                        assert row["recovery_profile"] == target.role
                        identities.add(receipt["store_id"])
                assert not envelopes and len(identities) == 6
                if backend == "raft":
                    # Require a retained copy in the only available quorum.
                    check_reopened = _rotate_stopped_metadata(
                        binary,
                        cluster.root,
                        incarnation,
                        {
                            node: cluster.root / f"metadata-{node}-replicas"
                            for node in members
                        },
                        cluster.metadata_procs,
                        cluster.process_env,
                        rings,
                        survivors[0] + 1,
                        [marker.encode()],
                        backend=backend,
                    )

            survivors = tuple(node for node in range(3) if node != issuer)
            cluster.restart_cold_majority(
                metadata=True, voters=survivors, inspect_stopped=inspect
            )
            successor = cluster.wait_for_metadata_work_owner(timeout_s=45)
            assert successor in survivors
            if backend == "raft":
                assert check_reopened is not None
                check_reopened([node + 1 for node in survivors])
            _observe_committed_transaction(cluster, issuer, tx)
            address = urlsplit(cluster.metadata_public_urls[successor])
            with requests.Session() as anonymous:
                anonymous.trust_env = False
                denied = anonymous.get(
                    f"http://{cluster.host}:{address.port}{address.path}/transactions/{tx}/status",
                    timeout=5,
                    allow_redirects=False,
                )
                assert denied.status_code in (401, 403), denied.status_code
                assert tx not in denied.text
            with cluster.connect_after_recovery() as db:
                query = "SELECT amount, note FROM lost_commit ORDER BY id"
                assert wait_until(
                    partial(_frozen_read, db, query, [(53, marker)]), timeout_s=45
                )
                assert (
                    db.execute(
                        "UPDATE lost_commit SET amount = amount + 1 WHERE id = 1"
                    ).rowcount
                    == 1
                )
                assert db.execute(query).fetchall() == [(54, marker)]
            _observe_committed_transaction(cluster, issuer, tx)
            request.node.user_properties.append(
                ("commit_disconnect", f"{backend}:{issuer + 1}:{successor + 1}:6")
            )
        finally:
            cluster.stop()
    record_volume_evidence(request)


def _encrypted_frozen_cluster(
    binary,
    monkeypatch,
    work,
    *,
    data_voters=3,
    cluster_type=MetadataPgwireRecoveryCluster,
):
    from test_encrypted_volume_recovery import keyring

    monkeypatch.setenv("TMPDIR", str(work))
    monkeypatch.setenv("ANTFLY_RAFT_CHECKPOINT_ENTRIES", "12")
    rings = {}
    for role in ("METADATA", "PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT"):
        rings[role] = keyring(work / f"{role}.json", role)
        monkeypatch.setenv(f"ANTFLY_RAFT_{role}_KEYRING", str(rings[role]))
    cluster = cluster_type(
        binary,
        data_voters=data_voters,
        backend="raft",
        root_parent=work,
        protect_primary=True,
        protect_raft_transfer=True,
        protect_raft_wal=True,
        data_health=True,
    )
    return cluster, rings


def _quepaxa_session_keys(monkeypatch, work):
    from test_encrypted_volume_recovery import keyring

    monkeypatch.setenv("TMPDIR", str(work))
    rings = {}
    for role in ("METADATA", "PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT"):
        rings[role] = ring = keyring(work / f"{role}.json", role)
        monkeypatch.setenv(f"ANTFLY_QUEPAXA_{role}_KEYRING", str(ring))
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", secrets.token_hex(16))
    return rings


@e2e_resource("antfly_process")
def test_encrypted_raft_rolling_catalog_rotation(monkeypatch, request):
    _rolling_catalog_rotation(monkeypatch, request, "raft")


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1", reason="enable QuePaxa qualification"
)
def test_encrypted_quepaxa_rolling_catalog_rotation(monkeypatch, request):
    _rolling_catalog_rotation(monkeypatch, request, "quepaxa")


def _quepaxa_catalog_samples(cluster, incarnation, *, offline=None, cut=None):
    """Confirm the same log position through each available local state machine."""
    from recovery.replica_roster import collect_quepaxa_catalog_cut

    def fetch(node, body):
        url = (
            cluster.metadata_admin_urls[node - 1] + "/internal/v1/catalog/recovery-cut"
        )

        def probe():
            try:
                response = requests.post(
                    url,
                    json=body,
                    headers=internal_service_headers(),
                    timeout=5,
                    allow_redirects=False,
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if response.status_code == 503:
                return None
            assert response.status_code == 200, (
                response.status_code,
                response.text[:100],
            )
            return response.json()

        return wait_until(probe, timeout_s=30)

    return collect_quepaxa_catalog_cut(
        fetch,
        [1, 2, 3],
        incarnation,
        cluster.voter_generation or "",
        offline=offline,
        index=cut,
    )


def _rolling_catalog_rotation(monkeypatch, request, backend):
    """Keep a writable majority while replacing catalog and account keys."""
    from encrypted_volumes import encrypted_image
    from test_encrypted_volume_recovery import keyring

    monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
    from recovery.metadata_auth import AuthMount
    from recovery.replica_directories import raft_catalog_stores
    from recovery.replica_roster import raft_catalog_caught_up
    from recovery.rolling import (
        raft_catalog_outage_cut,
        require_raft_catalog_restart,
        require_quepaxa_catalog_restart,
    )
    from recovery.quepaxa import catalog_targets

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))

    raft = backend == "raft"
    with encrypted_image(f"{backend}-rolling-catalog") as work:
        roles = ("METADATA", "AUTH") if raft else ("WAL", "METADATA", "AUTH")
        auth_setting = "ANTFLY_AUTH_DIRECTORY_KEYRING"
        auth_ring = keyring(work / "AUTH.json", "AUTH")
        data_auth = keyring(work / "data-auth.json", "data-auth")

        class CatalogCluster(MetadataPgwireRecoveryCluster):
            def _start(self):
                # Data gateways have their own accounts outside this rollout.
                self.process_env[auth_setting] = str(auth_ring)
                for voter in self.data_node_ids:
                    overrides = self.voter_consensus_keyrings.setdefault(voter, {})
                    overrides[auth_setting] = str(data_auth)
                super()._start()

        next_rings = {
            role: keyring(work / f"{role}-next.json", role + "-next") for role in roles
        }
        if raft:
            cluster, rings = _encrypted_frozen_cluster(
                binary, monkeypatch, work, cluster_type=CatalogCluster
            )
        else:
            rings = _quepaxa_session_keys(monkeypatch, work)
            cluster = CatalogCluster(binary, backend=backend, root_parent=work)
        try:
            assert cluster.metadata_auth_enabled
            # Every restart must recover the administrator from disk.
            cluster.process_env.pop("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD")
            rings["AUTH"] = auth_ring
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            query = "SELECT amount, note FROM rolling_catalog ORDER BY id"
            marker = secrets.token_hex(32)
            with cluster.connect() as db:
                create = "CREATE TABLE rolling_catalog (id BIGINT PRIMARY KEY, amount BIGINT, note TEXT)"
                if raft:
                    db.execute(create)
                else:
                    _create_quepaxa_relation(cluster, db, create)
                db.execute(f"INSERT INTO rolling_catalog VALUES (1, 0, '{marker}')")
                leader = cluster.pgwire_ports.index(db.info.port)
            incarnation = _check_response(
                cluster.metadata_snapshot_response(leader, request_timeout_s=5)
            )["status"]["metadata_incarnation"]
            assert re.fullmatch("[0-9a-f]{32}", incarnation)

            if not raft:
                assert incarnation == cluster.catalog_incarnation
                endpoint = (
                    cluster.metadata_admin_urls[leader]
                    + "/internal/v1/catalog/recovery-cut"
                )
                body = dict(node=leader + 1, incarnation=incarnation, generation="")
                assert requests.post(endpoint, json=body, timeout=5).status_code == 403
                for change, expected in (
                    ({"node": leader + 4}, 409),
                    ({"generation": "invalid"}, 409),
                    ({"index": 0}, 400),
                ):
                    response = requests.post(
                        endpoint,
                        headers=internal_service_headers(),
                        json=body | change,
                        timeout=5,
                    )
                    assert response.status_code == expected, response.status_code

            def position():
                statuses = cluster.metadata_statuses()
                current = metadata_quorum_leader_id(statuses, cluster_size=3)
                if current is None:
                    return None
                return int(statuses[current - 1]["metadata_raft_commit_index"])

            def caught_up(cut):
                statuses = cluster.metadata_statuses()
                if raft_catalog_caught_up(statuses, [1, 2, 3], incarnation, cut):
                    return statuses

            cut = wait_until(position, timeout_s=30) if raft else 1
            prior_prefix = None
            prior_after = None
            assert cut
            order = [leader, *(i for i in range(3) if i != leader)]
            identities = set()
            accounts = {}
            steps = []
            for amount, index in enumerate(order, 1):
                if raft:
                    before = wait_until(partial(caught_up, cut), timeout_s=30)
                    assert before, _metadata_status_observations(
                        cluster.last_metadata_statuses
                    )
                else:
                    before = _quepaxa_catalog_samples(cluster, incarnation)
                node = index + 1
                root = cluster.root / f"metadata-{node}-replicas"
                auth_root = cluster.root / f"metadata-{node}" / "metadata" / "auth"
                inputs = (
                    binary,
                    backend,
                    node,
                    root,
                    work / f"plan-{node}.json",
                    incarnation,
                    rings,
                    next_rings,
                )
                _metadata_rotation_plan(*inputs, auth_root=auth_root, expect_open=True)
                proc = cluster.metadata_procs[index]
                proc.kill()
                proc.wait(timeout=10)
                _assert_markers_absent(root, [marker.encode()])
                command, plan = _metadata_rotation_plan(*inputs, auth_root=auth_root)
                auth = AuthMount.capture(auth_root, auth_root.stat(), "auth")
                assert plan["auth"] == auth.document()
                stores = (
                    raft_catalog_stores(node)
                    if raft
                    else {
                        t.role: t
                        for t in catalog_targets(node, incarnation.encode().hex())
                    }
                )
                stores["auth"] = auth.target()
                assert plan["stores"].keys() == stores.keys()
                records = _catalog_account_counts(
                    binary, auth, auth_ring, plan["stores"]["auth"]
                )

                def step(*args):
                    return json.loads(
                        subprocess.check_output([*command, *args], timeout=90)
                    )

                assert step()["pending"] == list(stores)
                partial_result = step("--advance")
                assert partial_result["pending"] == list(stores)[1:]
                assert step() == partial_result
                with cluster.connect_after_recovery() as db:
                    assert db.info.port != cluster.pgwire_ports[index]
                    assert (
                        db.execute(
                            "UPDATE rolling_catalog SET amount = amount + 1 WHERE id = 1"
                        ).rowcount
                        == 1
                    )
                    assert db.execute(query).fetchall() == [(amount, marker)]
                previous = cut
                if raft:

                    def sample_survivors():
                        statuses = cluster.metadata_statuses()
                        assert statuses[index] is None
                        samples = statuses[:index] + statuses[index + 1 :]
                        try:
                            position_now = raft_catalog_outage_cut(
                                before, samples, incarnation, [1, 2, 3], node
                            )
                        except ValueError:
                            return None
                        if position_now > previous:
                            return samples, position_now

                    observed = wait_until(sample_survivors, timeout_s=30)
                    assert observed, _metadata_status_observations(
                        cluster.last_metadata_statuses
                    )
                    during, cut = observed
                else:
                    during = _quepaxa_catalog_samples(
                        cluster, incarnation, offline=node
                    )
                    cut = during[0]["index"]
                    assert cut > before[0]["index"]
                assert cut and cut > previous
                catalog_only = step("--advance")
                assert catalog_only["pending"] == ["auth"]
                assert catalog_only["stores"]["auth"] == plan["stores"]["auth"]
                assert step() == catalog_only
                completed = step("--advance")
                assert completed["pending"] == [] and step("--advance") == completed
                assert completed["auth"] == plan["auth"]
                assert completed["stores"].keys() == stores.keys()
                accounts[node] = (root, auth, completed["stores"]["auth"], records)
                for label, target in stores.items():
                    role = target.role.upper()
                    path = root / target.path
                    row = _verify_directory_key(
                        binary, path, target.owner, next_rings[role], role + "-next"
                    )
                    assert row == completed["stores"][label]
                    assert row["store_id"] == plan["stores"][label]["store_id"]
                    identities.add(row["store_id"])
                    _verify_directory_key(
                        binary,
                        path,
                        target.owner,
                        rings[role],
                        None,
                        require_unavailable=True,
                    )
                for role, ring in next_rings.items():
                    setting = (
                        auth_setting
                        if role == "AUTH"
                        else f"ANTFLY_{backend.upper()}_{role}_KEYRING"
                    )
                    cluster.process_env[setting] = str(ring)
                cluster.restart_crashed_node(metadata=True, index=index)
                if raft:
                    after = wait_until(partial(caught_up, cut), timeout_s=45)
                    assert after, _metadata_status_observations(
                        cluster.last_metadata_statuses
                    )
                    assert (
                        require_raft_catalog_restart(
                            {"before": before, "during": during, "after": after},
                            incarnation,
                            [1, 2, 3],
                            node,
                            previous,
                            prior_after,
                        )
                        == cut
                    )
                    prior_after = after
                else:
                    after = _quepaxa_catalog_samples(cluster, incarnation, cut=cut)
                    prior_prefix = require_quepaxa_catalog_restart(
                        {"before": before, "during": during, "after": after},
                        incarnation,
                        cluster.voter_generation or "",
                        [1, 2, 3],
                        node,
                        prior_prefix,
                    )
                steps.append([node, cut])
            assert len(identities) == 9
            auth_ring.rename(work / "withdrawn-AUTH.json")
            cluster.restart_cold_majority(
                metadata=True,
                voters=(order[0], order[2]),
                inspect_stopped=partial(
                    _audit_rolling_catalog,
                    binary,
                    backend,
                    work,
                    incarnation,
                    accounts,
                    next_rings,
                ),
            )
            with cluster.connect_after_recovery() as db:
                assert wait_until(
                    partial(_frozen_read, db, query, [(3, marker)]), timeout_s=45
                )
        finally:
            cluster.stop()
    request.node.user_properties.append(
        (f"{backend}_catalog_rotation", json.dumps(steps))
    )
    record_volume_evidence(request)


def _catalog_account_counts(binary, auth, ring, receipt):
    report = json.loads(
        subprocess.check_output(
            [binary, "storage", "verify-auth-store", auth.root, ring],
            stdin=subprocess.DEVNULL,
            timeout=60,
        )
    )
    assert report["version"] == 1 and report["owner"] == auth.owner
    assert report["directory"] == receipt
    users, policies = report["user_records"], report["policy_records"]
    assert type(users) is int and users > 0
    assert type(policies) is int and policies >= 0
    return users, policies


@pytest.mark.parametrize(
    "change",
    [
        {"owner": "other-voter"},
        {"directory": {"store_id": "different-store"}},
        {"user_records": 0},
        {"policy_records": -1},
    ],
)
def test_rolling_catalog_account_audit_rejects_invalid_recovery(monkeypatch, change):
    from types import SimpleNamespace

    auth = SimpleNamespace(root=Path("metadata-1/metadata/auth"), owner="voter")
    receipt = {"store_id": "original"}
    report = dict(
        version=1,
        owner=auth.owner,
        directory=receipt,
        user_records=1,
        policy_records=0,
    )
    monkeypatch.setattr(
        subprocess, "check_output", lambda *a, **kw: json.dumps(report).encode()
    )
    assert _catalog_account_counts("antfly", auth, "AUTH-next", receipt) == (1, 0)
    report.update(change)
    with pytest.raises(AssertionError):
        _catalog_account_counts("antfly", auth, "AUTH-next", receipt)


def _audit_rolling_catalog(binary, backend, work, incarnation, accounts, next_rings):
    """Verify every stopped account store and its catalog using successor keys only."""
    scripts = REPO_ROOT.parent / "scripts"
    collect = [
        sys.executable,
        "-B",
        scripts / f"collect_{backend}_catalog_inventory.py",
        "--members",
        *map(str, sorted(accounts)),
    ]
    if backend == "quepaxa":
        collect.extend(["--incarnation", incarnation])
    roots = []
    expected = {}
    for node, (root, auth, receipt, records) in accounts.items():
        roots.extend([root, auth.root])
        collect.extend(["--voter", str(node), root])
        if backend == "quepaxa":
            collect.append("WAL-next")
        collect.extend(["METADATA-next", "--auth-root", root, auth.root, "AUTH-next"])
        assert (
            _catalog_account_counts(binary, auth, next_rings["AUTH"], receipt)
            == records
        )
        expected[auth.root / "directory.key"] = (auth.owner, receipt["sha256"])
    inventory = work / "rolling-inventory.json"
    inventory.write_bytes(subprocess.check_output(collect, timeout=30))
    copies = json.loads(inventory.read_bytes())["copies"]
    assert {
        Path(row["path"]): (row["owner"], row["sha256"])
        for row in copies
        if row["format"] == "directory_key" and row["recovery_profile"] == "AUTH-next"
    } == expected
    profiles = work / "rolling-profiles.json"
    profiles.write_text(
        json.dumps(
            {
                role + "-next": {"keyring": str(path)}
                for role, path in next_rings.items()
            }
        )
    )
    report = json.loads(
        subprocess.check_output(
            [
                sys.executable,
                "-B",
                scripts / "verify_retained_backup_keys.py",
                inventory,
                "--antfly",
                binary,
                "--require-key-descriptors",
                "--keyring-profiles",
                profiles,
                *(arg for role in next_rings for arg in ("--retiring-key", role)),
                *(arg for root in roots for arg in ("--directory-envelope-root", root)),
            ],
            timeout=90,
        )
    )
    assert report["status"] == "verified_clear"
    assert sorted(
        item["envelope_count"] for item in report["directory_envelope_coverage"]
    ) == [1, 1, 1, 2, 2, 2]


def _metadata_rotation_plan(
    binary,
    backend,
    node,
    root,
    plan,
    incarnation,
    rings,
    next_rings,
    *,
    auth_root=None,
    agent_group=None,
    voter_generation=None,
    expect_open=False,
):
    command = [
        sys.executable,
        "-B",
        REPO_ROOT.parent / "scripts/rewrap_stopped_metadata.py",
        "--backend",
        backend,
        "--antfly",
        binary,
        "--root",
        root,
        "--node",
        str(node),
        "--incarnation",
        incarnation,
    ]
    if auth_root is not None:
        command.extend(["--auth-root", auth_root])
    if agent_group is not None:
        command.extend(["--agent-group", str(agent_group)])
    if voter_generation is not None:
        command.extend(["--voter-generation", voter_generation])
    for role in next_rings:
        command.extend(["--" + role.lower(), rings[role], next_rings[role]])
    if expect_open:
        result = subprocess.run(command, capture_output=True, timeout=10)
        assert (
            result.returncode != 0 and b"metadata voter is still open" in result.stderr
        ), result.stderr
        assert not result.stdout and not plan.exists()
        return
    raw = subprocess.check_output(command, timeout=90 if auth_root is not None else 30)
    plan.write_bytes(raw)
    command.extend(
        ["--plan", plan, "--expect-plan-sha256", hashlib.sha256(raw).hexdigest()]
    )
    document = json.loads(raw)
    return command, document


def _rotate_stopped_catalog(binary, cluster, rings, issuer, markers):
    work = cluster.root
    return _rotate_stopped_metadata(
        binary,
        work,
        cluster.catalog_incarnation,
        {node: work / f"metadata-{node}-replicas" for node in range(1, 4)},
        cluster.metadata_procs,
        cluster.process_env,
        rings,
        issuer,
        markers,
    )


def _rotate_stopped_metadata(
    binary,
    work,
    incarnation,
    roots,
    processes,
    env,
    rings,
    issuer,
    markers,
    *,
    backend="quepaxa",
    agent_group=None,
    prior_root=None,
    fleet_scopes=None,
    voter_generation=None,
):
    """Authenticate and rewrap one stopped metadata group and a retained issuer."""
    from test_encrypted_volume_recovery import keyring

    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.evidence import file_generation, pin_inventory_file
        from recovery.key_dependency import EnvelopeDependency
        from recovery.quepaxa import catalog_targets, metadata_mount_digest
        from recovery.retained_inventory import directory_envelope_members
        from recovery.replica_directories import (
            raft_catalog_stores,
            raft_catalog_mount_digest,
        )

    assert len(roots) == len(processes) == 3 and issuer in roots
    assert all(process.poll() is not None for process in processes)
    scope = incarnation.encode().hex()
    raft = backend == "raft"
    assert backend in ("raft", "quepaxa")
    if raft:
        assert agent_group is None and voter_generation is None and prior_root is None

    def stores_for(node):
        if raft:
            return raft_catalog_stores(node)
        return {
            t.role: t for t in catalog_targets(node, scope, agent_group=agent_group)
        }

    key_roles = ("METADATA",) if raft else ("WAL", "METADATA")
    retained_ref = f"retained-0/node-{issuer}/"
    if agent_group is not None:
        retained_ref += f"agent-{agent_group}/"

    if prior_root is None:
        retained = shutil.copytree(
            roots[issuer], work / "retained-catalog", symlinks=True
        )
    else:
        assert (
            voter_generation is not None
            and not (prior_root / "quepaxa-generation.v1").exists()
        )
        retained = prior_root
    profiles = {}
    receipts = {}
    mounts = {}
    next_rings = {}
    for role in key_roles:
        successor = f"{role}-next"
        next_rings[role] = keyring(work / f"{successor}.json", successor)
        profiles[role] = {"keyring": str(rings[role])}
        profiles[successor] = {"keyring": str(next_rings[role])}

    def plan_rotation(node, root, plan):
        command, document = _metadata_rotation_plan(
            binary,
            backend,
            node,
            root,
            plan,
            incarnation,
            rings,
            next_rings,
            agent_group=agent_group,
            voter_generation=voter_generation if root != prior_root else None,
        )
        mounts[root] = document["mount_sha256"]
        return command, document["stores"]

    def payload_hashes():
        hashes = {}
        for root in [*roots.values(), retained]:
            envelopes, _, generations, _ = directory_envelope_members(
                root, track_payloads=True
            )
            for path, pin in generations.items():
                if path not in envelopes and path.is_file():
                    hashes[path] = pin_inventory_file(path, pin, {})[1]
        return hashes

    original = payload_hashes()
    live_ids = set()
    pins = []
    for node, root in roots.items():
        _assert_markers_absent(root, markers)
        plan = work / f"rotation-{node}.json"
        completed = work / f"rotation-{node}-completed.json"
        command, planned = plan_rotation(node, root, plan)
        for expected in (["apply" if raft else "metadata"], []):
            raw = subprocess.check_output([*command, "--advance"], timeout=30)
            result = json.loads(raw)
            assert result["pending"] == expected
        completed.write_bytes(raw)
        pins.append(
            dict(
                root=str(root),
                plan=plan.name,
                plan_sha256=file_sha256(plan).hex(),
                completion=completed.name,
                completion_sha256=file_sha256(completed).hex(),
            )
        )
        for label, target in stores_for(node).items():
            path = root / target.path
            role = target.role.upper()
            row = _verify_directory_key(
                binary, path, target.owner, next_rings[role], role + "-next"
            )
            assert result["stores"][label] == row
            EnvelopeDependency.directory_rotation(
                planned[label],
                row,
                owner=target.owner,
                path=path,
                predecessor=role,
                successor=role + "-next",
            )
            receipts[path / "directory.key"] = row
            live_ids.add(row["store_id"])
    assert len(live_ids) == 2 * len(roots)
    _assert_markers_absent(retained, markers)
    targets = stores_for(issuer)
    pending = set()
    for label, target in targets.items():
        role = target.role.upper()
        path = retained / target.path
        receipts[path / "directory.key"] = _verify_directory_key(
            binary, path, target.owner, rings[role], role
        )
        _verify_directory_key(
            binary, path, target.owner, next_rings[role], None, require_unavailable=True
        )
        pending.add(label)
    manifest = work / "catalog-inventory.json"
    profile_file = work / "catalog-rings.json"
    profile_file.write_text(json.dumps(profiles))

    def audit(
        code, *, omit=None, live_only=False, retained_only=False, output=manifest
    ):
        command = [
            sys.executable,
            "-B",
            REPO_ROOT.parent / f"scripts/collect_{backend}_catalog_inventory.py",
            *([] if raft else ["--incarnation", incarnation]),
            "--members",
            *map(str, roots),
        ]
        if agent_group is not None:
            command.extend(["--agent-group", str(agent_group)])
        if voter_generation is not None:
            command.extend(["--voter-generation", voter_generation])
        for node, root in roots.items():
            command.extend(
                ["--voter", str(node), root, *(role + "-next" for role in key_roles)]
            )
        audited = list(roots.values())
        if not live_only:
            audited.append(retained)
            command.extend(["--retained", str(issuer), retained])
            for label, target in targets.items():
                role = target.role.upper()
                command.append(role if label in pending else role + "-next")
        candidate = json.loads(subprocess.check_output(command, timeout=15))
        if retained_only:
            audited = [retained]
            candidate["copies"] = [
                row
                for row in candidate["copies"]
                if Path(row["path"]).is_relative_to(retained)
            ]
        rows = candidate["copies"]
        envelopes = [row for row in rows if row["format"] == "directory_key"]
        expected_paths = {Path(row["path"]) for row in envelopes}
        for envelope in tuple(expected_paths):
            expected_paths.update(
                {envelope.parent / "wal.protection", envelope.parent / "wal/index"}
            )
            for name in ("checkpoint.index", "replay.index"):
                path = envelope.parent / "wal" / name
                if path.exists():
                    expected_paths.add(path)
        assert len(rows) == len(expected_paths)
        assert {Path(row["path"]) for row in rows} == expected_paths
        assert {Path(row["path"]) for row in envelopes} == {
            path
            for path in receipts
            if any(path.is_relative_to(root) for root in audited)
        }
        for row in rows:
            receipt = receipts[Path(row.get("envelope", row["path"]))]
            assert row.get("envelope_sha256", row["sha256"]) == receipt["sha256"]
            assert file_sha256(Path(row["path"])).hex() == row["sha256"]
            assert row["recovery_profile"] == receipt["wrapping_key_id"]
            assert row["owner"] == receipt["key_dependency"]["member"]
        candidate["copies"] = [
            row
            for row in rows
            if omit is None
            or (row["ref"] != omit and not row["ref"].startswith(omit + "/"))
        ]
        output.write_text(json.dumps(candidate))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
                output,
                "--antfly",
                binary,
                "--require-key-descriptors",
                "--keyring-profiles",
                profile_file,
                *(arg for role in key_roles for arg in ("--retiring-key", role)),
                *(
                    arg
                    for root in audited
                    for arg in ("--directory-envelope-root", root)
                ),
            ],
            capture_output=True,
            timeout=60,
        )
        assert result.stdout, result.stderr
        report = json.loads(result.stdout)
        if result.returncode != code:
            problems = {
                section: sorted(
                    {
                        (str(row.get("status")), str(row.get("reason")))
                        for row in report.get(section, [])
                        if row.get("status") != "verified"
                    }
                )
                for section in ("copies", "directory_envelope_coverage")
            }
            pytest.fail(
                f"expected audit status {code}, got {result.returncode}: {problems}"
            )
        return report

    def check_dependencies():
        expected = 1 if pending else 0
        full = audit(expected)
        dependencies = _check_voter_fleet(
            manifest, [*roots.values(), retained], full, list(key_roles), expected
        )
        resources = dependencies["scopes"][0]["resources"]
        assert len(resources) == len(full["copies"])
        # Each catalog envelope occupies one resource even when a copy shares
        # its owner and store ID with a live voter.
        indexed = {}
        for key in dependencies["key_index"]:
            for use in key["resources"]:
                assert use["scope_id"] == "voter"
                assert use["component_indices"] == [0]
                resource = resources[use["resource_index"]]
                ref = resource["resource"]["ref"]
                assert ref not in indexed
                indexed[ref] = key["key_reference"], resource["sha256"]
        assert indexed == {
            row["ref"]: (row["recovery_profile"], row["sha256"])
            for row in json.loads(manifest.read_bytes())["copies"]
        }
        assert {
            item["ref"] for item in full["copies"] if item["status"] == "requires_key"
        } == {
            ref
            for ref in indexed
            if any(
                ref == retained_ref + role or ref.startswith(retained_ref + role + "/")
                for role in pending
            )
        }
        assert [
            (row["status"], row["envelope_count"])
            for row in full["directory_envelope_coverage"]
        ] == [("verified", 2)] * 4

    # Even a clean live inventory needs an independent cold recovery receipt.
    _check_voter_fleet(
        manifest,
        list(roots.values()),
        audit(0, live_only=True),
        list(key_roles),
        2,
        rotation_pins=pins,
    )
    for label, target in targets.items():
        partial = audit(2, omit=retained_ref + label)
        missing = partial["directory_envelope_coverage"][-1]
        assert missing["unlisted_envelopes"] == [f"{target.path}/directory.key"]
        for control in ("wal.protection", "wal/index"):
            partial = audit(2, omit=f"{retained_ref}{label}/{control}")
            missing = partial["directory_envelope_coverage"][-1]
            assert missing["reason"] == "incomplete_metadata_wal_controls", missing
    check_dependencies()

    command, planned = plan_rotation(issuer, retained, work / "retained-plan.json")
    for label, target in targets.items():
        assert planned[label] == receipts[retained / target.path / "directory.key"]
    for label, target in targets.items():
        for node, root in [*roots.items(), (issuer, retained)]:
            directory = root / stores_for(node)[label].path
            assert any(path.is_relative_to(directory) for path in original)
        report = json.loads(
            subprocess.check_output([*command, "--advance"], timeout=30)
        )
        pending.remove(label)
        assert report["pending"] == sorted(pending)
        for store_label, store in targets.items():
            envelope = retained / store.path / "directory.key"
            if store == target:
                receipts[envelope] = report["stores"][store_label]
            else:
                assert report["stores"][store_label] == receipts[envelope]
        assert json.loads(subprocess.check_output(command, timeout=30)) == report
        check_dependencies()
    assert (
        json.loads(subprocess.check_output([*command, "--advance"], timeout=30))
        == report
    )
    if fleet_scopes is not None:
        for name, disks in (
            ("catalog", list(roots.values())),
            ("retained", [retained]),
        ):
            output = work / f"{name}-rotation-inventory.json"
            audited = audit(
                0,
                live_only=name == "catalog",
                retained_only=name == "retained",
                output=output,
            )
            audit_file = work / f"{name}-rotation-report.json"
            audit_file.write_text(json.dumps(audited))
            fleet_scopes.append(
                dict(
                    id=name,
                    audit="retained-backup-keys",
                    key_dependency_version=1,
                    scope=dict(
                        repository_roots=[],
                        directory_envelope_roots=list(map(str, disks)),
                    ),
                    inventory=output.name,
                    inventory_sha256=file_sha256(output).hex(),
                    report=audit_file.name,
                    report_sha256=file_sha256(audit_file).hex(),
                    retiring_keys=list(key_roles),
                    retiring_archive_ciphers=[],
                    **({"voter_rotations": pins} if name == "catalog" else {}),
                )
            )
    assert payload_hashes() == original
    for role, ring in next_rings.items():
        env[f"ANTFLY_{backend.upper()}_{role}_KEYRING"] = str(ring)
    # Both generations share catalog owners. Only a same-generation copy can be promoted.
    rows = [
        row
        for row in json.loads(manifest.read_bytes())["copies"]
        if row["format"] == "directory_key"
    ]
    paths = {row["ref"]: Path(row["path"]) for row in rows}
    owners = {row["ref"]: row["owner"] for row in rows}

    def preflight(wal_root, projection_root):
        roster = LiveReplicaOwners()
        roster.index_scope("metadata", paths, work, owners)
        for node, root in roots.items():
            selected = {
                (
                    (wal_root if label == "wal" else projection_root)
                    if node == issuer
                    else root
                )
                / target.path
                / "directory.key"
                for label, target in stores_for(node).items()
            }
            stores = {
                row["ref"]: row["recovery_profile"]
                for row in rows
                if paths[row["ref"]] in selected
            }
            assert len(stores) == 2
            member = dict(
                cluster=incarnation, voter=str(node), scope_id="metadata", stores=stores
            )
            assert roster.bind_member(member, paths, owners, work) == dict.fromkeys(
                stores, node
            )

    preflight(roots[issuer], roots[issuer])
    if prior_root is None:
        preflight(retained, retained)
    with pytest.raises(ValueError, match="mixed (Raft|QuePaxa) catalog roots"):
        preflight(roots[issuer], retained)
    if prior_root is None:
        # Force cold recovery to use the rewrapped retained copy for this voter.
        roots[issuer].rename(work / "parked-catalog")
        retained.rename(roots[issuer])
    assert mounts[roots[issuer]] != mounts[retained]

    def check_reopened(nodes):
        for node in nodes:
            root = roots[node]
            source = retained if prior_root is None and node == issuer else root
            stores = stores_for(node).values()
            directories = [root, *(root / store.path for store in stores)]

            def check_mount():
                if voter_generation is not None:
                    assert (
                        root / "quepaxa-generation.v1"
                    ).read_text() == voter_generation
                observed = {path: file_generation(path.lstat()) for path in directories}
                digest = (
                    raft_catalog_mount_digest(root, observed, node)
                    if raft
                    else metadata_mount_digest(root, observed)
                )
                assert digest == mounts[source]

            check_mount()
            for store in stores:
                role = store.role.upper()
                row = _verify_directory_key(
                    binary,
                    root / store.path,
                    store.owner,
                    next_rings[role],
                    role + "-next",
                )
                assert row == receipts[source / store.path / "directory.key"]
            check_mount()

    return check_reopened


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_quepaxa_session_expiry(monkeypatch, request):
    _check_encrypted_session_expiry(monkeypatch, request, "quepaxa")


@e2e_resource("antfly_process")
def test_encrypted_raft_session_expiry(monkeypatch, request):
    _check_encrypted_session_expiry(monkeypatch, request, "raft")


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_quepaxa_session_reconnect(monkeypatch, request):
    _check_encrypted_session_expiry(monkeypatch, request, "quepaxa", continuity=True)


@e2e_resource("antfly_process")
def test_encrypted_raft_session_rollback_retention(monkeypatch, request):
    _check_encrypted_session_expiry(monkeypatch, request, "raft", continuity=True)


def _poll_session_probe(connection, begin_if_available, *, timeout_s=None):
    # An HTTP receipt can resolve the original ROLLBACK while libpq still
    # reports INERROR. Psycopg's connection context manager would send
    # COMMIT on return or ROLLBACK on failure, even with autocommit enabled.
    with closing(connection) as db:
        if timeout_s is None:
            return begin_if_available(db)
        return wait_until(
            lambda: begin_if_available(db), timeout_s=timeout_s, interval_s=2
        )


@pytest.mark.parametrize("persistent", [False, True])
@pytest.mark.parametrize("outcome", ["idle", "stale", "aborted", "unresolved"])
def test_session_probe_closes_without_another_command(monkeypatch, persistent, outcome):
    from types import SimpleNamespace
    from unittest.mock import Mock

    psycopg = pytest.importorskip("psycopg")
    tx = "a" * 32

    class Unknown(psycopg.errors.StatementCompletionUnknown):
        diag = SimpleNamespace(
            message_detail=json.dumps(dict(transaction_id=tx, retryable=False))
        )

    # A plain close is the only permitted cleanup. A connection context
    # would require __exit__ to commit or roll back the failed socket.
    db = SimpleNamespace(
        info=SimpleNamespace(
            port=1001,
            transaction_status=psycopg.pq.TransactionStatus.IDLE
            if outcome == "idle"
            else psycopg.pq.TransactionStatus.INERROR,
        ),
        execute=Mock(
            side_effect=Unknown() if outcome in ("aborted", "unresolved") else None
        ),
        close=Mock(),
    )
    cluster = SimpleNamespace(pgwire_ports=[1001])
    observe = Mock(
        side_effect=AssertionError("unresolved") if outcome == "unresolved" else None
    )
    monkeypatch.setitem(globals(), "_observe_transaction_decision", observe)

    def finish(connection):
        _finish_transaction_once(cluster, connection, "ROLLBACK")
        return True

    if outcome in ("stale", "unresolved"):
        with pytest.raises(AssertionError):
            _poll_session_probe(db, finish, timeout_s=1 if persistent else None)
    else:
        assert _poll_session_probe(db, finish, timeout_s=1 if persistent else None)
    db.execute.assert_called_once_with("ROLLBACK")
    if outcome in ("aborted", "unresolved"):
        observe.assert_called_once_with(cluster, 0, tx, "aborted")
    else:
        observe.assert_not_called()
    db.close.assert_called_once_with()


def _check_encrypted_session_expiry(monkeypatch, request, backend, *, continuity=False):
    from encrypted_volumes import encrypted_image

    psycopg = pytest.importorskip("psycopg")

    class LimitedCluster(MetadataPgwireRecoveryCluster):
        session_limits = dict(ttl_seconds=60, cleanup_interval_seconds=1, max_count=1)

        def current_issuer(self):
            if self.backend == "quepaxa":
                return self.quepaxa_metadata_work_owner_once()
            leader = self.metadata_stable_leader_id(timeout_s=30)
            assert leader is not None, self.debug_logs()
            return leader - 1

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image(f"{backend}-session-expiry") as work:
        if backend == "raft":
            cluster, _ = _encrypted_frozen_cluster(
                binary, monkeypatch, work, cluster_type=LimitedCluster
            )
        else:
            _quepaxa_session_keys(monkeypatch, work)
            cluster = LimitedCluster(binary, backend="quepaxa", root_parent=work)
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            abandoned = cluster.connect()
            try:
                started = time.monotonic_ns()
                abandoned.execute("BEGIN")
                owner = cluster.current_issuer()
                assert owner == cluster.pgwire_ports.index(abandoned.info.port)
                denials = []
                admissions = []
                connections = []
                startup_deadline = None

                def begin_if_available(db):
                    try:
                        db.execute("BEGIN")
                    except psycopg.errors.TooManyConnections:
                        assert (
                            db.info.transaction_status
                            == psycopg.pq.TransactionStatus.IDLE
                        )
                        denials.append(time.monotonic_ns() - started)
                        return False
                    assert (
                        db.info.transaction_status
                        == psycopg.pq.TransactionStatus.INTRANS
                    )
                    admissions.append(
                        (
                            time.monotonic_ns() - started,
                            cluster.pgwire_ports.index(db.info.port),
                        )
                    )
                    _finish_transaction_once(cluster, db, "ROLLBACK")
                    return True

                def begin_on_new_connection():
                    connecting = time.monotonic_ns()
                    try:
                        connection = (
                            cluster.connect_after_recovery(
                                startup_deadline=startup_deadline
                            )
                            if startup_deadline is not None
                            else cluster.connect()
                        )
                    except psycopg.OperationalError as exc:
                        exc.add_note(
                            f"session probes denied={len(denials)} "
                            f"admitted={len(admissions)} "
                            f"startup_ns={time.monotonic_ns() - connecting}"
                        )
                        raise
                    connections.append(
                        (
                            time.monotonic_ns() - connecting,
                            cluster.pgwire_ports.index(connection.info.port) + 1,
                        )
                    )
                    return _poll_session_probe(connection, begin_if_available)

                assert not begin_on_new_connection(), "session limit was ignored"
                cluster.restart_cold_majority(
                    metadata=True,
                    voters=tuple(index for index in range(3) if index != owner),
                )
            finally:
                abandoned.close()
            assert not begin_on_new_connection(), "cold restart lost the occupied slot"
            replacement = cluster.current_issuer()
            assert replacement is not None and replacement != owner
            polling = time.monotonic_ns() - started
            if backend == "raft" or continuity:
                # Shared command owners retain a detached abort decision
                # for a second TTL. Each poll here authenticates anew.
                if backend == "quepaxa":
                    startup_deadline = time.monotonic() + 150
                assert wait_until(
                    begin_on_new_connection,
                    timeout_s=150,
                    interval_s=2,
                ), cluster.debug_logs()
            else:
                # Observe the replacement owner's quota on one connection,
                # independently of repeated authentication and discovery.
                assert _poll_session_probe(
                    cluster.connect(), begin_if_available, timeout_s=150
                ), cluster.debug_logs()
            released, issuer = admissions[0]
            initial_denials = len(denials)
            assert issuer != owner
            assert released >= 60_000_000_000, "slot released before expiry"
            if backend == "quepaxa":
                if continuity:
                    assert initial_denials > 2, (
                        "no repeated reconnects before admission"
                    )
                second_start = time.monotonic_ns() - started
                if continuity:
                    startup_deadline = time.monotonic() + 90
                assert wait_until(
                    begin_on_new_connection, timeout_s=90, interval_s=2
                ), "released slot unavailable to a new client"
            elif continuity:
                # Keep one new socket through the successful probe's rollback
                # retention. Only SQLSTATE 53300 is pollable. Never replay a
                # statement after a connection, scope or uncertain outcome error.
                second = cluster.connect()
                second_start = time.monotonic_ns() - started
                assert _poll_session_probe(second, begin_if_available, timeout_s=90), (
                    cluster.debug_logs()
                )
            if backend == "quepaxa" or continuity:
                assert len(denials) > initial_denials, (
                    "rollback retention was not exercised"
                )
                assert admissions[1][0] - released >= 60_000_000_000
        finally:
            cluster.stop()
    observations = {
        "original_voter": owner + 1,
        "admitting_voter": issuer + 1,
        "initial_denial_ns": denials[0],
        "restart_denial_ns": denials[1],
        "poll_start_ns": polling,
        "admitted_ns": released,
        "quota_denials": initial_denials,
        "probe": "fresh" if backend == "raft" or continuity else "persistent",
    }
    if backend == "quepaxa" or continuity:
        observations["second_quota_denials"] = len(denials) - initial_denials
        observations["second_poll_start_ns"] = second_start
        field = (
            "fresh_admitted_ns" if backend == "quepaxa" else "persistent_admitted_ns"
        )
        observations[field] = admissions[1][0]
    for key, value in observations.items():
        request.node.user_properties.append(("session_expiry_" + key, value))
    slowest_ns, slowest_voter = max(connections)
    request.node.user_properties.extend(
        [
            ("pgwire_slowest_startup_ns", slowest_ns),
            ("pgwire_slowest_startup_voter", slowest_voter),
        ]
    )
    record_volume_evidence(request)


def _create_quepaxa_relation(cluster, db, statement):
    psycopg = pytest.importorskip("psycopg")

    def create():
        try:
            db.execute(statement)
        except psycopg.errors.TooManyConnections as exc:
            if (
                "No schema change was admitted." not in str(exc)
                or json.loads(exc.diag.message_detail or "{}").get("retryable")
                is not True
            ):
                raise
            return False
        return True

    assert wait_until(create, timeout_s=30, interval_s=0.5), cluster.debug_logs()


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_quepaxa_metadata_sessions(monkeypatch, request):
    from encrypted_volumes import encrypted_image

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("quepaxa-sessions") as work:
        rings = _quepaxa_session_keys(monkeypatch, work)
        cluster = MetadataPgwireRecoveryCluster(
            binary, backend="quepaxa", root_parent=work
        )
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            marker = secrets.token_hex(32)
            aborted = secrets.token_hex(32)
            pending = secrets.token_hex(32)
            with cluster.connect() as db:
                _create_quepaxa_relation(
                    cluster,
                    db,
                    "CREATE TABLE session_seed (id BIGINT PRIMARY KEY, note TEXT)",
                )
                db.execute("BEGIN")
                db.execute(f"INSERT INTO session_seed VALUES (1, '{aborted}')")
                db.execute("ROLLBACK")
                assert db.execute("SELECT note FROM session_seed").fetchall() == []
                db.execute("BEGIN")
                db.execute(f"INSERT INTO session_seed VALUES (2, '{marker}')")
                db.execute("COMMIT")
            owner = cluster.quepaxa_metadata_work_owner_once()
            assert owner is not None, cluster.debug_logs()

            check_reopened = None

            def inspect():
                nonlocal check_reopened
                check_reopened = _rotate_stopped_catalog(
                    binary,
                    cluster,
                    rings,
                    owner + 1,
                    [marker.encode(), aborted.encode(), pending.encode()],
                )

            # Crash the issuer while a client can still see its private write.
            # Closing the connection first would exercise graceful rollback.
            interrupted = cluster.connect()
            try:
                interrupted.execute("BEGIN")
                interrupted.execute(f"INSERT INTO session_seed VALUES (3, '{pending}')")
                assert interrupted.execute(
                    "SELECT note FROM session_seed WHERE id = 3"
                ).fetchall() == [(pending,)]
                assert cluster.quepaxa_metadata_work_owner_once() == owner
                cluster.restart_cold_majority(
                    metadata=True,
                    voters=tuple(index for index in range(3) if index != owner),
                    inspect_stopped=inspect,
                )
            finally:
                interrupted.close()
            with cluster.connect_after_recovery() as db:
                assert cluster.quepaxa_metadata_work_owner_once() != owner
                db.execute("BEGIN")
                assert db.execute("SELECT note FROM session_seed").fetchall() == [
                    (marker,)
                ]
                db.execute("COMMIT")
                # An abandoned write must not leave the primary key unusable.
                replacement = secrets.token_hex(32)
                db.execute("BEGIN")
                db.execute(f"INSERT INTO session_seed VALUES (3, '{replacement}')")
                db.execute("COMMIT")
            with cluster.connect_after_recovery() as db:
                assert db.execute(
                    "SELECT note FROM session_seed WHERE id = 3"
                ).fetchall() == [(replacement,)]

            assert check_reopened is not None
            check_reopened([node for node in range(1, 4) if node != owner + 1])
            # Require the rewrapped retained voter to participate in a quorum
            # with one voter holding the post-failover write.
            successor = cluster.quepaxa_metadata_work_owner_once()
            assert successor is not None and successor != owner
            cluster.restart_cold_majority(metadata=True, voters=(owner, successor))
            with cluster.connect_after_recovery() as db:
                db.execute("BEGIN")
                assert sorted(
                    db.execute("SELECT note FROM session_seed").fetchall()
                ) == sorted([(marker,), (replacement,)])
                db.execute("COMMIT")
            check_reopened((owner + 1, successor + 1))
        finally:
            cluster.stop()
    record_volume_evidence(request)


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize("compacted", [False, True], ids=["full-history", "checkpoint"])
def test_quepaxa_encrypted_frozen_replacement(monkeypatch, request, compacted):
    """Require a fresh voter to recover a frozen import and its later update."""
    from encrypted_volumes import encrypted_image

    psycopg = pytest.importorskip("psycopg")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("quepaxa-frozen") as work:
        rings = _quepaxa_session_keys(monkeypatch, work)
        cluster = MetadataPgwireRecoveryCluster(
            binary,
            backend="quepaxa",
            data_voters=4,
            root_parent=work,
            repair_placements=True,
        )
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            historical, live = secrets.token_hex(32), secrets.token_hex(32)
            query = "SELECT amount, note FROM frozen_transfer ORDER BY id"

            with cluster.connect() as db, cluster.connect() as older:
                try:
                    _create_quepaxa_relation(
                        cluster,
                        db,
                        "CREATE TABLE frozen_transfer (id BIGINT PRIMARY KEY, amount BIGINT, note TEXT)",
                    )
                except psycopg.errors.StatementCompletionUnknown as exc:
                    # Only the explicit committed diagnostic permits moving
                    # to a read probe. Never issue CREATE again.
                    if (
                        exc.diag.message_primary
                        != "mutation committed but its acknowledgement could not be prepared; do not replay"
                        or json.loads(exc.diag.message_detail or "{}").get("retryable")
                        is not False
                    ):
                        raise
                    assert (
                        db.execute(
                            "SELECT id, amount, note FROM frozen_transfer"
                        ).fetchall()
                        == []
                    )

                # CREATE can return while the data voters are still installing
                # the catalog. Establish the empty baseline before either
                # transaction pins a snapshot or requests a frozen import.
                assert wait_until(partial(_frozen_read, db, query, []), timeout_s=30), (
                    cluster.debug_logs()
                )
                older.execute("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY")
                assert older.execute("SELECT 1::BIGINT").fetchall() == [(1,)]
                reader_idle_since = time.monotonic()
                _begin_frozen_transfer(cluster, db)
                with db.cursor().copy(
                    "COPY frozen_transfer FROM STDIN WITH (FORMAT CSV, FREEZE)"
                ) as stream:
                    stream.write(f"1,52,{historical}\n")
                db.execute(
                    f"UPDATE frozen_transfer SET amount = 53, note = '{live}' WHERE id = 1"
                )
                _commit_frozen_once(cluster, db)
                if compacted:
                    # Cross the catalog's 15s owner lease even on a fast import.
                    # Only background renewal may keep the original reader alive.
                    time.sleep(max(0, reader_idle_since + 17 - time.monotonic()))
                assert older.execute(query).fetchall() == [(52, historical)]
                older.execute("COMMIT")
                assert db.execute(query).fetchall() == [(53, live)]

            def enrollments():
                paths = list(cluster.root.rglob("table-db.frozen-import-*.enrolled"))
                return paths if len(paths) == 3 else None

            markers = wait_until(enrollments, timeout_s=45)
            assert markers, cluster.debug_logs()
            (group,) = {int(m.parent.name.removeprefix("group-")) for m in markers}
            (scope,) = {m.stem.removeprefix("table-db.frozen-import-") for m in markers}
            original = {int(m.parent.parent.name.split("-")[1]) for m in markers}
            (incoming,) = set(cluster.data_node_ids) - original
            outgoing = max(original)
            successors = original - {outgoing} | {incoming}
            replica = cluster.root / f"data-{incoming}-replicas"
            target = replica / f"group-{group}"
            assert not target.exists()
            if compacted:
                # Compact after publication, before requesting a seal. Every
                # potential donor must have published a durable checkpoint.
                command = cluster._data_command
                with monkeypatch.context() as patch:
                    patch.setattr(
                        cluster,
                        "_data_command",
                        lambda index: [
                            *command(index),
                            "--quepaxa-compact-group",
                            str(group),
                        ],
                    )
                    for node in sorted(original):
                        index = cluster.data_node_ids.index(node)
                        process = cluster.data_procs[index]
                        root = cluster.root / f"data-{node}-replicas" / f"group-{group}"
                        (cursor,) = root.rglob("quepaxa-applied.v1")
                        application, _ = applied_checkpoint(cursor.read_bytes(), group)
                        process.kill()
                        process.wait(timeout=10)
                        cluster.restart_crashed_node(metadata=False, index=index)
                        assert wait_until(
                            lambda: any(root.rglob("quepaxa-voter-wal.v1")),
                            timeout_s=60,
                        ), cluster.debug_logs()
                        (selected,) = root.rglob("quepaxa-voter-wal.v1")
                        generation = selected.read_bytes()[4:20].hex()
                        image = (
                            selected.parent
                            / f"quepaxa-wal-{generation}"
                            / "quepaxa-compaction-snapshot.v1"
                        )
                        assert image.stat().st_size > 0
                        audit = [
                            binary,
                            "storage",
                            "verify-quepaxa-compaction",
                            selected.parent,
                            cluster.catalog_incarnation.encode().hex(),
                            str(application),
                            str(group),
                            "1",
                        ]
                        receipt = json.loads(
                            subprocess.check_output(
                                audit, env=cluster.process_env, timeout=30
                            )
                        )
                        assert receipt["id"] == generation
                        assert (
                            receipt["transfer"]["transfer_scope"]
                            == (
                                cluster.process_env[
                                    "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"
                                ]
                            )
                        )
                        assert receipt["transfer"]["frozen_key_id"]
                        for invalid in (
                            audit[:-2] + [str(group + 1), "1"],
                            audit + ["--max-input-bytes", "1"],
                        ):
                            rejected = subprocess.run(
                                invalid,
                                env=cluster.process_env,
                                capture_output=True,
                                timeout=30,
                            )
                            assert rejected.returncode != 0 and not rejected.stdout

            # The SQL catalog can place additional tables on this disk.
            # Every initial shard has three voters out of four. A group
            # containing the retiring voter will advance exactly one epoch.
            def placement_epochs():
                snapshots = cluster.metadata_snapshots()
                if not snapshots or not all(snapshots):
                    return None
                plans = []
                for snapshot in snapshots:
                    groups = {
                        int(intent["record"]["group_id"])
                        for intent in snapshot["placement_intents"]
                    }
                    rosters = _placement_rosters(snapshot, groups)
                    if rosters.get(group) != original or any(
                        len(nodes) != 3 for nodes in rosters.values()
                    ):
                        return None
                    plans.append(
                        {
                            g: 2 if outgoing in nodes else 1
                            for g, nodes in rosters.items()
                        }
                    )
                return plans[0] if all(plan == plans[0] for plan in plans) else None

            epochs = wait_until(placement_epochs, timeout_s=30)
            assert epochs, cluster.debug_logs()
            # TRUNCATE can leave this voter with a retired table generation
            # absent from current placement. Pin it before changing membership.
            historical_groups = {
                int(marker.parent.name.removeprefix("group-"))
                for marker in replica.glob("group-*/table-directory-key.enrolled")
            } - epochs.keys()
            roots = cluster._replacement_roots(original | successors)
            url = f"{cluster.metadata_admin_urls[0]}/internal/v1/nodes/{outgoing}/shutdown"
            response = requests.put(
                url,
                headers=internal_service_headers(),
                json={"type": "remove", "reason": "e2e"},
                timeout=10,
            )
            assert response.status_code == 202, response.text

            def placement_state():
                return [
                    (
                        _placement_rosters(snapshot, [group]),
                        [
                            (
                                row["voter_count"],
                                row["healthy_voter_reports"],
                                row["transition_pending"],
                            )
                            for row in snapshot.get("merged_group_statuses", [])
                            if int(row["group_id"]) == group
                        ],
                    )
                    for snapshot in cluster.metadata_snapshots()
                    if snapshot
                ]

            def admitted():
                snapshots = cluster.metadata_snapshots()
                if len(snapshots) != len(cluster.metadata_admin_urls) or not all(
                    s and _placement_rosters(s, [group])[group] == successors
                    for s in snapshots
                ):
                    return False
                if not all(
                    (
                        cluster.root
                        / f"data-{n}-replicas"
                        / f"quepaxa-data-admitted-{group}-epoch-2"
                    ).is_file()
                    for n in successors
                ):
                    return False
                status = requests.get(
                    url, headers=internal_service_headers(), timeout=5
                )
                return (
                    status.status_code != 503
                    and _check_response(status)["safe_to_terminate"]
                )

            assert wait_until(admitted, timeout_s=90), cluster.debug_logs()

            handoff = cluster._activation_handoff(group, original, successors, roots, 1)
            activation = reconcile_activation(
                voters=[1, 2, 3], incarnation=cluster.catalog_incarnation, **handoff
            )
            for observation in handoff["records"].values():
                origin = observation["plan"]["restore_origin"]
                assert origin["target"]["shard_id"] == group
            sealed = wait_until(
                lambda: _pin_quepaxa_archives(cluster, original, activation),
                timeout_s=10,
            )
            assert sealed, cluster.debug_logs()
            live_pins = {}

            def inspect():
                audited = _audit_quepaxa_archives(
                    cluster, [(original, activation, sealed)], rings["WAL"]
                )
                assert audited and all(
                    pin["compacted"] == compacted for _, _, _, pin in audited
                )
                for node in cluster.data_node_ids:
                    _assert_markers_absent(
                        cluster.root / f"data-{node}-replicas",
                        [historical.encode(), live.encode()],
                    )
                identity = (replica / "root_identity.checkpoint").read_bytes()
                ((primary, owner), _) = _table_directory_stores(
                    replica, group, identity
                )
                history = hashlib.sha256(
                    b"antfly/quepaxa/frozen-primary/v1\x00" + owner.encode()
                ).hexdigest()
                # Published restore targets require a verified physical image
                # even when their donor still has its entire WAL.
                replay = target / f"table-db.frozen-import-{scope}"
                archive = primary / f"frozen-archive-{scope}"
                assert archive.is_dir() and not replay.exists()
                voter = (replica / QuePaxaShard.wal_path(group, incoming, 2)).parent
                assert (voter / "quepaxa-compaction-snapshot.v1").is_file()
                _verify_directory_key(
                    binary, primary, owner, rings["PRIMARY"], "PRIMARY"
                )
                _verify_directory_key(
                    binary, archive, history, rings["PRIMARY"], "PRIMARY"
                )
                _verify_directory_key(binary, archive, owner, rings["PRIMARY"], None)
                retained = {archive: history}
                for old in historical_groups:
                    retained.update(_table_directory_stores(replica, old, identity))
                live_pins.update(
                    _check_frozen_roster(
                        cluster,
                        replica,
                        group,
                        identity,
                        "quepaxa",
                        retained,
                        epochs=epochs,
                        historical_groups=historical_groups,
                        rotate_voter=True,
                    )
                )

            before = placement_state()
            cluster.restart_cold_majority(
                metadata=False,
                voters=tuple(
                    cluster.data_node_ids.index(n) for n in (incoming, min(original))
                ),
                inspect_stopped=inspect,
            )
            with cluster.connect() as db:
                retries = {}

                recovered = partial(_frozen_read, db, query, [(53, live)], retries)
                assert wait_until(recovered, timeout_s=45), (
                    f"{group=} {incoming=} {original=} {retries=} {before=} "
                    f"after={placement_state()}\n{cluster.debug_logs()}"
                )
                # A read on the recovered quorum proves the incoming voter
                # is serving. Rejoin the third successor before starting a
                # new transaction, which can involve other catalog groups.
                (third,) = successors - {incoming, min(original)}
                cluster.restart_crashed_node(
                    metadata=False, index=cluster.data_node_ids.index(third)
                )
                assert wait_until(admitted, timeout_s=45), cluster.debug_logs()
                assert (
                    cluster._assert_activation(group, original, successors, roots)
                    == activation
                )
                db.execute("BEGIN")
                assert (
                    db.execute(
                        "UPDATE frozen_transfer SET amount = 54 WHERE id = 1"
                    ).rowcount
                    == 1
                )
                _commit_frozen_once(cluster, db)
                assert db.execute(query).fetchall() == [(54, live)]
                assert live_pins and all(
                    file_sha256(path).hex() == digest
                    for path, digest in live_pins.items()
                )
        finally:
            cluster.stop()
    record_volume_evidence(request)


@e2e_resource("antfly_process")
def test_raft_encrypted_frozen_generation(monkeypatch, request):
    """Freeze historical births and update the live relation in one SQL commit."""
    from encrypted_volumes import encrypted_image

    psycopg = pytest.importorskip("psycopg")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("raft-frozen") as work:
        cluster, rings = _encrypted_frozen_cluster(binary, monkeypatch, work)
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            historical = secrets.token_hex(32)
            live = secrets.token_hex(32)
            with (
                cluster.connect() as db,
                cluster.connect() as older,
                cluster.connect() as independent,
            ):
                db.execute(
                    "CREATE TABLE frozen_seed (id BIGINT PRIMARY KEY, amount BIGINT, note TEXT)"
                )
                independent.execute("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY")
                assert independent.execute("SELECT 1::BIGINT AS amount").fetchall() == [
                    (1,)
                ]
                older.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                assert (
                    older.execute(
                        "SELECT amount FROM frozen_seed ORDER BY id"
                    ).fetchall()
                    == []
                )
                approved_groups = _placed_raft_groups(cluster)
                db.execute("BEGIN")
                db.execute("TRUNCATE frozen_seed")
                with db.cursor().copy(
                    "COPY frozen_seed FROM STDIN WITH (FORMAT CSV, FREEZE)"
                ) as stream:
                    stream.write(f"1,52,{historical}\n2,55,{live}\n")
                db.execute(
                    f"UPDATE frozen_seed SET amount = 53, note = '{live}' WHERE id = 1"
                )
                db.execute("COMMIT")
                approved_groups.update(_placed_raft_groups(cluster))
                assert db.execute(
                    "SELECT amount FROM frozen_seed ORDER BY id"
                ).fetchall() == [(53,), (55,)]

                # The older cut sees frozen births and excludes the later update.
                assert older.execute(
                    "SELECT amount, note FROM frozen_seed ORDER BY id"
                ).fetchall() == [(52, historical), (55, live)]
                # Reading the predecessor before TRUNCATE registered a range
                # that cannot be validated against the new table at commit.
                with pytest.raises(psycopg.errors.SerializationFailure):
                    older.execute("COMMIT")
                assert independent.execute(
                    "SELECT amount, note FROM frozen_seed ORDER BY id"
                ).fetchall() == [(52, historical), (55, live)]
                independent.execute("COMMIT")

                for amount in range(79, 85):
                    assert (
                        db.execute(
                            f"UPDATE frozen_seed SET amount = {amount} WHERE id = 1"
                        ).rowcount
                        == 1
                    )

            live_pins = {}
            predecessors = set()

            def inspect():
                transfers = 0
                sealed = 0
                markers = list(cluster.root.rglob("table-db.frozen-import-*.enrolled"))
                assert len(markers) == len(cluster.data_node_ids), cluster.debug_logs()
                for marker in markers:
                    frozen = marker.with_suffix("")
                    replica = frozen.parent.parent
                    _assert_markers_absent(
                        replica, [historical.encode(), live.encode()]
                    )
                    identity = (replica / "root_identity.checkpoint").read_bytes()
                    group = int(frozen.parent.name.removeprefix("group-"))
                    ((primary, owner), _) = _table_directory_stores(
                        replica, group, identity, "raft"
                    )
                    history = hashlib.sha256(
                        b"antfly/raft/frozen-primary/v1\x00" + owner.encode()
                    ).hexdigest()
                    journal = hashlib.sha256(
                        b"antfly/raft/change-journal/v1\x00" + history.encode()
                    ).hexdigest()
                    _verify_directory_key(
                        binary, primary, owner, rings["PRIMARY"], "PRIMARY"
                    )
                    _verify_directory_key(
                        binary, frozen, history, rings["PRIMARY"], "PRIMARY"
                    )
                    _verify_directory_key(binary, frozen, owner, rings["PRIMARY"], None)
                    # The image is sealed by file identity. A directory rewrap
                    # must leave the old wrapping key in the retained inventory.
                    images = list(
                        frozen.with_name(frozen.name + ".generation-images").glob(
                            "*/generation-image.json"
                        )
                    )
                    for manifest in images:
                        sealed += 1
                        image = manifest.parent
                        _verify_directory_key(
                            binary, image, history, rings["PRIMARY"], "PRIMARY"
                        )
                        envelope = image / "directory.key"
                        before = envelope.stat()
                        encoded = envelope.read_bytes()
                        denied = subprocess.run(
                            [
                                binary,
                                "storage",
                                "rewrap-directory-primary",
                                image,
                                history,
                                rings["PRIMARY"],
                                rings["DATA"],
                            ],
                            capture_output=True,
                            timeout=15,
                        )
                        assert denied.returncode == 1, denied.stderr
                        after = envelope.stat()
                        assert before.st_ino == after.st_ino
                        assert before.st_mtime_ns == after.st_mtime_ns
                        assert encoded == envelope.read_bytes()

                    _verify_directory_key(
                        binary,
                        frozen / "change_journal",
                        journal,
                        rings["PRIMARY"],
                        "PRIMARY",
                    )

                    old_groups = _remaining_table_groups(
                        replica, approved_groups, group
                    )
                    predecessors.update(replica / f"group-{old}" for old in old_groups)
                    live_pins.update(
                        _check_frozen_roster(
                            cluster,
                            replica,
                            group,
                            identity,
                            "raft",
                            {
                                frozen: history,
                                frozen / "change_journal": journal,
                                **{manifest.parent: history for manifest in images},
                            },
                            historical_groups=old_groups,
                            rotate_voter=True,
                        )
                    )
                    node = int(replica.name.split("-")[1])
                    ((wal, wal_owner),) = _raft_wal_directories(
                        replica, node, (group,), identity
                    )
                    snapshots = wal.parent.parent / "snapshots"
                    for snapshot in snapshots.glob("state-*.snap"):
                        _raft_snapshot_command(
                            binary,
                            snapshot,
                            wal_owner,
                            rings["WAL"],
                            transfer=rings["DATA_SNAPSHOT"],
                            scope=cluster.process_env[
                                "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"
                            ],
                            frozen=True,
                        )
                        transfers += 1
                assert sealed, cluster.debug_logs()
                assert transfers, cluster.debug_logs()

            cluster.restart_cold_majority(
                metadata=False, voters=(0, 1, 2), inspect_stopped=inspect
            )
            with cluster.connect() as db:
                recovered = partial(
                    _frozen_read,
                    db,
                    "SELECT amount FROM frozen_seed ORDER BY id",
                    [(84,), (55,)],
                )
                assert wait_until(recovered, timeout_s=45), cluster.debug_logs()
                assert (
                    db.execute(
                        "UPDATE frozen_seed SET amount = 85 WHERE id = 1"
                    ).rowcount
                    == 1
                )
                assert db.execute(
                    "SELECT amount FROM frozen_seed ORDER BY id"
                ).fetchall() == [(85,), (55,)]
                assert set(cluster.voter_primary_keyrings) == set(cluster.data_node_ids)
                # TRUNCATE can finish removing an obsolete group after restart.
                # Only a fully removed, previously identified predecessor is
                # exempt. Missing live files and partial removals still fail.
                assert live_pins
                for path, digest in live_pins.items():
                    try:
                        assert file_sha256(path).hex() == digest, path
                    except FileNotFoundError:
                        (obsolete,) = predecessors.intersection(path.parents)
                        with pytest.raises(FileNotFoundError):
                            obsolete.lstat()
        finally:
            cluster.stop()
    record_volume_evidence(request)


def _raft_counter(cluster, session, index, name):
    port = cluster.data_health_ports[index]
    metrics = session.get(f"http://{cluster.host}:{port}/metrics", timeout=5)
    metrics.raise_for_status()
    return next(
        float(line.split()[1])
        for line in metrics.text.splitlines()
        if line.startswith(f"antfly_raft_{name}_total ")
    )


@e2e_resource("antfly_process")
def test_raft_encrypted_frozen_checkpoint_catches_up_offline_voter(
    monkeypatch, request
):
    _check_frozen_install(monkeypatch, request, replacement=False)


@e2e_resource("antfly_process")
def test_raft_encrypted_frozen_checkpoint_installs_on_replacement(monkeypatch, request):
    _check_frozen_install(monkeypatch, request, replacement=True)


def _check_frozen_install(monkeypatch, request, *, replacement):
    """Force a snapshot install and verify the receiver re-encrypted both cuts."""
    from encrypted_volumes import encrypted_image
    from test_encrypted_volume_recovery import keyring

    pytest.importorskip("psycopg")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("raft-frozen-install") as work, requests.Session() as session:
        cluster, rings = _encrypted_frozen_cluster(
            binary, monkeypatch, work, data_voters=4 if replacement else 3
        )
        counter = partial(_raft_counter, cluster, session)
        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            historical, live = secrets.token_hex(32), secrets.token_hex(32)
            with cluster.connect() as db:
                db.execute(
                    "CREATE TABLE frozen_transfer (id BIGINT PRIMARY KEY, amount BIGINT, note TEXT)"
                )
                approved_groups = _placed_raft_groups(cluster)
                _begin_frozen_transfer(cluster, db)
                with db.cursor().copy(
                    "COPY frozen_transfer FROM STDIN WITH (FORMAT CSV, FREEZE)"
                ) as stream:
                    stream.write(f"1,52,{historical}\n")
                db.execute(
                    f"UPDATE frozen_transfer SET amount = 53, note = '{live}' WHERE id = 1"
                )
                _commit_frozen_once(cluster, db)
                approved_groups.update(_placed_raft_groups(cluster))

                def enrollments():
                    paths = list(
                        cluster.root.rglob("table-db.frozen-import-*.enrolled")
                    )
                    return paths if len(paths) == 3 else None

                markers = wait_until(enrollments, timeout_s=45)
                assert markers, cluster.debug_logs()
                (group,) = {int(m.parent.name.removeprefix("group-")) for m in markers}
                (scope,) = {
                    m.stem.removeprefix("table-db.frozen-import-") for m in markers
                }
                leader = int(cluster.wait_for_group_leader(group)["leader_store_id"])
                original = {int(m.parent.parent.name.split("-")[1]) for m in markers}
                assert leader in original and len(original) == 3
                outgoing = max(original - {leader})
                if replacement:
                    (node,) = set(cluster.data_node_ids) - original
                else:
                    node = outgoing
                receiver = cluster.data_node_ids.index(node)
                replica = cluster.root / f"data-{node}-replicas"
                identity = (replica / "root_identity.checkpoint").read_bytes()
                target = replica / f"group-{group}"
                archive = target / "table-db" / f"frozen-archive-{scope}"
                assert not archive.exists()
                if replacement:
                    assert not target.exists()
                else:
                    proc = cluster.data_procs[receiver]
                    proc.kill()
                    proc.wait(timeout=10)

                # Compact before the new voter joins or the offline voter returns.
                leader_index = cluster.data_node_ids.index(leader)
                publications = "snapshot_compaction_completions"
                before = counter(leader_index, publications)
                snapshots = (
                    cluster.root
                    / f"data-{leader}-replicas"
                    / f"group-{group}"
                    / f"node-{leader}"
                    / "snapshots"
                )
                previous = set(snapshots.glob("state-*.snap"))
                # The completion counter spans all groups, including the
                # retired SQL generation. Drive the full compaction window
                # and require a new checkpoint for this specific table.
                for amount in range(54, 94):
                    _advance_frozen_checkpoint(db, amount)
                assert wait_until(
                    lambda: (
                        counter(leader_index, publications) >= before + 2
                        and set(snapshots.glob("state-*.snap")) - previous
                    ),
                    timeout_s=45,
                ), cluster.debug_logs()
                voters = original
                if replacement:
                    from test_scaling import _metadata_mutation_once

                    assert not target.exists()
                    _metadata_mutation_once(
                        cluster.metadata_admin_urls,
                        "PUT",
                        f"/internal/v1/nodes/{outgoing}/shutdown",
                        operation="replace frozen table voter",
                        json_body={"type": "remove", "reason": "e2e"},
                    )
                    voters = original - {outgoing} | {node}

                    # No writes while the new learner catches up. Both the
                    # installed checkpoint and its membership must be fresh.
                    def applied():
                        snapshots = cluster.metadata_snapshots(request_timeout_s=3)
                        return len(snapshots) == len(
                            cluster.metadata_admin_urls
                        ) and all(
                            snap and _raft_roster_applied(snap, {group: voters})
                            for snap in snapshots
                        )

                    assert wait_until(applied, timeout_s=100), cluster.debug_logs()
                else:
                    cluster.restart_crashed_node(metadata=False, index=receiver)
                assert (
                    db.execute(
                        "UPDATE frozen_transfer SET amount = 94 WHERE id = 1"
                    ).rowcount
                    == 1
                )
                assert wait_until(
                    lambda: (
                        counter(receiver, "directory_checkpoint_installs") > 0
                        and (archive / "directory.key").is_file()
                    ),
                    timeout_s=90,
                ), cluster.debug_logs()

            def inspect():
                ((primary, owner), _) = _table_directory_stores(
                    replica, group, identity, "raft"
                )
                _assert_markers_absent(replica, [historical.encode(), live.encode()])
                history = hashlib.sha256(
                    b"antfly/raft/frozen-primary/v1\x00" + owner.encode()
                ).hexdigest()
                _verify_directory_key(
                    binary, primary, owner, rings["PRIMARY"], "PRIMARY"
                )
                _verify_directory_key(
                    binary, archive, history, rings["PRIMARY"], "PRIMARY"
                )
                _verify_directory_key(binary, archive, owner, rings["PRIMARY"], None)
                retained = {archive: history}
                if not replacement:
                    # This voter already owned the original import when it
                    # went offline. Installing a checkpoint adds another cut.
                    original_import = target / f"table-db.frozen-import-{scope}"
                    retained[original_import] = history
                    retained[original_import / "change_journal"] = hashlib.sha256(
                        b"antfly/raft/change-journal/v1\x00" + history.encode()
                    ).hexdigest()
                    images = target / (original_import.name + ".generation-images")
                    for seal in images.glob("*/generation-image.json"):
                        retained[seal.parent] = history
                _check_frozen_roster(
                    cluster,
                    replica,
                    group,
                    identity,
                    "raft",
                    retained,
                    historical_groups=_remaining_table_groups(
                        replica, approved_groups, group
                    ),
                )
                ((wal, wal_owner),) = _raft_wal_directories(
                    replica, node, (group,), identity
                )
                snapshots = list((wal.parent.parent / "snapshots").glob("state-*.snap"))
                assert snapshots, cluster.debug_logs()
                successor = keyring(work / "retained-wal.json", "retained-wal")
                inspect_cut = partial(
                    _raft_snapshot_command,
                    binary,
                    owner=wal_owner,
                    transfer=rings["DATA_SNAPSHOT"],
                    scope=cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"],
                    frozen=True,
                )
                for snapshot in snapshots:
                    original = inspect_cut(snapshot, old=rings["WAL"])
                    # Rotate a retained name independently of the live voter.
                    link = (
                        snapshot.parent / "retained" / f"{secrets.token_hex(32)}.snap"
                    )
                    link.parent.mkdir(exist_ok=True)
                    link.hardlink_to(snapshot)
                    try:
                        rotated = inspect_cut(link, old=rings["WAL"], new=successor)
                        assert rotated == dict(
                            inspect_cut(link, old=successor), changed=True
                        )
                        assert (
                            rotated["transfer_dependencies"]
                            == original["transfer_dependencies"]
                        )
                        assert inspect_cut(snapshot, old=rings["WAL"]) == original
                    finally:
                        link.unlink()

            if replacement:
                # Require the new member for quorum on the first cold read.
                voters = {node, leader}
            cluster.restart_cold_majority(
                metadata=False,
                voters=tuple(cluster.data_node_ids.index(n) for n in sorted(voters)),
                inspect_stopped=inspect,
            )
            with cluster.connect() as db:
                recovered = partial(
                    _frozen_read,
                    db,
                    "SELECT amount FROM frozen_transfer ORDER BY id",
                    [(94,)],
                )
                assert wait_until(recovered, timeout_s=45), cluster.debug_logs()
        finally:
            cluster.stop()
    record_volume_evidence(request)


@e2e_resource("antfly_process")
@pytest.mark.parametrize("data_voters", [3, 5])
def test_raft_encrypted_checkpoint_catches_up_offline_voter(
    monkeypatch, data_voters, request
):
    from encrypted_volumes import encrypted_image
    from test_encrypted_volume_recovery import keyring

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("raft-checkpoint") as work, requests.Session() as session:
        monkeypatch.setenv("TMPDIR", str(work))
        monkeypatch.setenv("ANTFLY_RAFT_CHECKPOINT_ENTRIES", "12")
        setting = "ANTFLY_RAFT_WAL_KEYRING"
        transfer_setting = "ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING"
        for role in (
            setting,
            "ANTFLY_RAFT_DATA_KEYRING",
            "ANTFLY_RAFT_PRIMARY_KEYRING",
        ):
            monkeypatch.delenv(role, raising=False)
        transfer = keyring(work / "transfer.json", "initial-transfer")
        monkeypatch.setenv(transfer_setting, str(transfer))
        cluster = ThreeByThreeBackupCluster(
            binary,
            backend="raft",
            root_parent=work,
            protect_primary=True,
            protect_raft_transfer=True,
            protect_raft_wal=True,
            data_health=True,
            data_voters=data_voters,
            snapshot_enrollment_nodes=(4, 5) if data_voters == 3 else None,
        )

        counter = partial(_raft_counter, cluster, session)

        try:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            table = "checkpoint_transfer"
            _create_full_roster_table(cluster, session, table, {"num_shards": 1})
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            )
            assert topology, cluster.debug_logs()
            (group,) = topology[1]
            node = cluster.data_node_ids[0]
            _rewrap_stopped_groups(
                cluster,
                cluster._data_volume(node) / f"data-{node}-replicas",
                [group],
                Path(cluster.process_env["ANTFLY_RAFT_PRIMARY_KEYRING"]),
                keyring(work / "unused-primary.json", "unused-primary"),
                expect_open=True,
            )
            docs = {"seed": {"body": "initial"}}
            _batch_cluster_docs_when_writable(cluster, session, table, inserts=docs)
            # A second write observes the committed format barrier while
            # every member is still available for the capability probe.
            followup = {"ready": {"body": "admitted"}}
            _batch_cluster_docs_when_writable(cluster, session, table, inserts=followup)
            docs.update(followup)
            if data_voters == 3:
                # The log crosses the compaction threshold twice while one
                # voter is registered but has no verifier enrollment. Writes must continue.
                def append_probe():
                    batch = {f"probe-{len(docs)}": {"body": "pending"}}
                    _batch_cluster_docs_when_writable(
                        cluster, session, table, inserts=batch
                    )
                    docs.update(batch)

                def publications():
                    return sum(
                        counter(i, "snapshot_compaction_completions")
                        for i in range(data_voters)
                    )

                for _ in range(26):
                    append_probe()
                _assert_group_local_rows(cluster, topology, docs)
                assert publications() == 0, cluster.debug_logs()
                assert any(
                    f"directory compaction deferred group_id={group} err=StoreRootEnrollmentChanged"
                    in path.read_text()
                    for path in cluster.data_log_paths
                ), cluster.debug_logs()
                cluster._enroll_store_roots(nodes=(6,))

                def admitted():
                    append_probe()
                    return publications() > 0

                assert wait_until(admitted, timeout_s=30, interval_s=0.25), (
                    cluster.debug_logs()
                )
            _assert_group_local_rows(cluster, topology, docs)
            _create_graph_index(
                session, cluster.data_api_urls[0], table, with_field=True
            )
            targets = ["ready"]
            docs["seed"]["parent_id"] = targets[0]
            initial = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts={"seed": docs["seed"]},
                sync_level="full_index",
            )
            assert initial and initial["inserted"] == 1
            _check_graph_edge(
                session,
                cluster,
                cluster.data_api_urls,
                table,
                GraphEdge("seed", targets[0]),
                edge_type="parent",
            )
            leader = int(cluster.wait_for_group_leader(group)["leader_store_id"]) - 4
            # Leave the write endpoint and leader running on a bare majority.
            laggards = tuple(i for i in range(1, data_voters) if i != leader)[
                : data_voters // 2
            ]

            def check_receivers():
                _assert_group_local_rows(cluster, topology, docs, voters=laggards)
                _check_graph_edge(
                    session,
                    cluster,
                    [cluster.data_api_urls[i] for i in laggards],
                    table,
                    GraphEdge("seed", targets[-1], tuple(targets[:-1])),
                    edge_type="parent",
                )

            def audit_graph(replica):
                identity = (replica / "root_identity.checkpoint").read_bytes()
                (primary, owner), _ = _table_directory_stores(
                    replica, group, identity, "raft"
                )
                verify_graph_files(
                    binary,
                    primary,
                    owner,
                    Path(cluster.process_env["ANTFLY_RAFT_PRIMARY_KEYRING"]),
                )
                _assert_markers_absent(
                    replica, _retained_row_markers(dict(enumerate(targets[1:])))
                )

            def force_checkpoint(prefix):
                leader = (
                    int(cluster.wait_for_group_leader(group)["leader_store_id"]) - 4
                )
                assert leader not in laggards
                for i in laggards:
                    proc = cluster.data_procs[i]
                    proc.kill()
                    proc.wait(timeout=10)
                publications = "snapshot_compaction_completions"
                before = counter(leader, publications)
                for i in range(40):
                    batch = {f"{prefix}{i}": {"body": secrets.token_hex(32)}}
                    if i == 0:
                        # Commit a different adjacency before both compactions.
                        # Retain all former targets to detect stale reverse edges.
                        targets.append(secrets.token_hex(24))
                        batch = {
                            targets[-1]: batch[f"{prefix}{i}"],
                            "seed": {"body": "initial", "parent_id": targets[-1]},
                        }
                    _batch_cluster_docs_when_writable(
                        cluster,
                        session,
                        table,
                        inserts=batch,
                        offline_data=laggards,
                    )
                    docs.update(batch)
                assert wait_until(
                    lambda: counter(leader, publications) >= before + 2, timeout_s=45
                ), cluster.debug_logs()
                for i in laggards:
                    cluster.restart_crashed_node(metadata=False, index=i)
                # Generate a new append after the disconnected peers return.
                final = {f"{prefix}-tail": {"body": secrets.token_hex(32)}}
                _batch_cluster_docs_when_writable(
                    cluster, session, table, inserts=final
                )
                docs.update(final)
                assert wait_until(
                    lambda: all(
                        counter(i, "directory_checkpoint_installs") > 0
                        for i in laggards
                    ),
                    timeout_s=90,
                ), cluster.debug_logs()
                check_receivers()

            force_checkpoint("doc")
            old = Path(cluster.process_env[setting])
            new = work / "next-wal.json"
            next_id = "replacement-checkpoint-key"
            new.touch(mode=0o600)
            new.write_text(
                json.dumps(
                    {
                        "active": next_id,
                        "keys": [
                            {
                                "id": next_id,
                                "key": secrets.token_hex(32),
                                "cipher": "aes256-gcm",
                            }
                        ],
                    }
                )
            )

            def voter_paths(i):
                node = cluster.data_node_ids[i]
                replica = cluster.root / f"data-{node}-replicas"
                identity = (replica / "root_identity.checkpoint").read_bytes()
                ((wal, owner),) = _raft_wal_directories(
                    replica, node, (group,), identity
                )
                return replica, wal, owner, wal.parent.parent / "snapshots"

            # The live replica owns the root lock until it exits.
            _, _, live_owner, live_snapshots = voter_paths(laggards[0])
            live = next(live_snapshots.glob("state-*.snap"))
            _raft_snapshot_command(binary, live, live_owner, old, new, reject=True)
            # Reopen the newly installed generation after an unclean stop.
            # A second transfer would mask a failure to persist the cut.
            for i in laggards:
                recovered = cluster.data_procs[i]
                recovered.kill()
                recovered.wait(timeout=10)
            markers = [
                v["body"].encode() for v in docs.values() if len(v["body"]) == 64
            ]
            assert len(markers) == 41
            markers += [base64.b64encode(marker) for marker in markers]
            scope = cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]
            wrong = keyring(work / "wrong-transfer.json", "initial-transfer")
            references = {}
            for i in laggards:
                replica, wal, owner, snapshots = voter_paths(i)
                audit_graph(replica)
                snapshot = min(snapshots.glob("state-*.snap"))
                original = _raft_snapshot_command(
                    binary, snapshot, owner, old, transfer=transfer, scope=scope
                )
                inode = snapshot.stat().st_ino
                for ring_path, expected_scope in (
                    (wrong, scope),
                    (transfer, secrets.token_hex(16)),
                ):
                    for replacement in (None, new):
                        _raft_snapshot_command(
                            binary,
                            snapshot,
                            owner,
                            old,
                            replacement,
                            transfer=ring_path,
                            scope=expected_scope,
                            reject=True,
                        )
                    assert snapshot.stat().st_ino == inode
                    assert not list(snapshots.glob("state-*.snap.tmp-*"))
                    assert (
                        _raft_snapshot_command(binary, snapshot, owner, old)["sha256"]
                        == original["sha256"]
                    )
                before = _verify_directory_key(binary, wal, owner, old, "test")
                planned = data_voters == 5 and i == laggards[-1]
                reference, historical = _rotate_raft_snapshots(
                    binary,
                    snapshots,
                    owner,
                    old,
                    new,
                    next_id,
                    transfer,
                    scope,
                    planned=planned,
                )
                # Snapshot payloads and the WAL directory have separate
                # envelopes even though both use the same wrapping keyring.
                assert _verify_directory_key(binary, wal, owner, old, "test") == before
                audit = partial(
                    _audit_snapshot_keys,
                    binary,
                    [(wal, owner)],
                    old,
                    new,
                    reference,
                    transfer,
                    scope,
                )
                outstanding = set() if planned else {reference}
                audit(old_paths={wal / "directory.key"} | outstanding)
                subprocess.run(
                    [
                        binary,
                        "storage",
                        "rewrap-directory-primary",
                        wal,
                        owner,
                        old,
                        new,
                    ],
                    timeout=15,
                    capture_output=True,
                    check=True,
                )
                after = _verify_directory_key(binary, wal, owner, new, next_id)
                assert after["store_id"] == before["store_id"]
                _verify_directory_key(binary, wal, owner, old, None)
                audit(old_paths=outstanding)
                retained = _raft_snapshot_command(
                    binary, reference, owner, old, new, transfer=transfer, scope=scope
                )
                assert retained["changed"] is not planned
                assert (
                    retained["transfer_dependencies"]
                    == original["transfer_dependencies"]
                )
                _raft_snapshot_command(binary, reference, owner, old, reject=True)
                audit(old_paths=set(), snapshot_rotation=planned)
                if historical:
                    historical.unlink()
                references[i] = reference
                _assert_markers_absent(replica, markers)
            with monkeypatch.context() as keys:
                keys.setitem(cluster.process_env, setting, str(new))
                cluster.restart_crashed_nodes(metadata=False, indices=laggards)
            check_receivers()
            assert all(
                counter(i, "directory_checkpoint_installs") == 0 for i in laggards
            )

            # Keep historical keys on donors for older cuts. Returning voters
            # receive only the replacement, so an old transfer cannot pass.
            recipient = _rotate_transfer_ring(work, transfer)
            with monkeypatch.context() as keys:
                keys.setitem(cluster.process_env, setting, str(new))
                keys.setitem(cluster.process_env, transfer_setting, str(recipient))
                force_checkpoint("rotated")
                for i in laggards:
                    proc = cluster.data_procs[i]
                    proc.kill()
                    proc.wait(timeout=10)
                    replica, wal, owner, snapshots = voter_paths(i)
                    audit_graph(replica)
                    current = max(
                        snapshots.glob("state-*.snap"),
                        key=lambda path: int(path.name.split("-")[1]),
                    )
                    _raft_snapshot_command(
                        binary, current, owner, new, transfer=recipient, scope=scope
                    )
                    _raft_snapshot_command(
                        binary,
                        references[i],
                        owner,
                        new,
                        transfer=recipient,
                        scope=scope,
                        reject=True,
                    )
                    _audit_snapshot_keys(
                        binary,
                        [(wal, owner)],
                        old,
                        new,
                        references[i],
                        transfer,
                        scope,
                        old_paths=set(),
                        historical_paths={references[i]},
                    )
                    # Expire only the hard link created by this drill. Recheck
                    # every remaining copy with the replacement key alone.
                    references[i].unlink()
                    _audit_snapshot_keys(
                        binary,
                        [(wal, owner)],
                        old,
                        new,
                        None,
                        recipient,
                        scope,
                        old_paths=set(),
                        historical_paths=set(),
                    )
                cluster.restart_crashed_nodes(metadata=False, indices=laggards)
                check_receivers()
                assert all(
                    counter(i, "directory_checkpoint_installs") == 0 for i in laggards
                )
        finally:
            cluster.stop()
    record_volume_evidence(request)


@e2e_resource("antfly_process")
@pytest.mark.parametrize("transition", ["split", "merge"])
def test_encrypted_raft_document_cold_majorities(
    monkeypatch, transition, secondary_index_recovery
):
    from encrypted_volumes import encrypted_image

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image(f"raft-doc-{transition}") as work:
        _isolate_owner_workspace(monkeypatch, work)
        cluster = ThreeByThreeBackupCluster(
            binary,
            backend="raft",
            root_parent=work,
            protect_primary=True,
            protect_raft_transfer=True,
            protect_raft_wal=True,
            data_voters=5,
            automatic_split_bytes=32 * 1024 if transition == "split" else None,
        )
        try:
            with secondary_index_recovery(cluster, work):
                if transition == "split":
                    _exercise_cold_split_writes(
                        cluster,
                        write_before_restart=False,
                        cold_catalog=True,
                        verify_protection=True,
                        rotate_quorum=True,
                    )
                else:
                    _exercise_encrypted_document_merge(cluster)
        finally:
            cluster.stop()


@e2e_resource("antfly_process")
@pytest.mark.parametrize("transition", ["split", "merge"])
@pytest.mark.parametrize(
    ("protection", "data_voters"),
    [
        pytest.param("volume", 3, id="volume"),
        pytest.param("directory", 3, id="directory"),
        pytest.param("transfer", 3, id="transfer"),
        pytest.param("transfer", 5, id="transfer-five"),
    ],
)
def test_encrypted_volume_raft_relational_index_cold_majorities(
    monkeypatch, transition, protection, data_voters, secondary_index_recovery
):
    from encrypted_volumes import encrypted_image

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image(f"raft-{transition}") as work:
        _isolate_owner_workspace(monkeypatch, work)
        cluster = ThreeByThreeBackupCluster(
            binary,
            backend="raft",
            root_parent=work,
            protect_primary=protection != "volume",
            protect_raft_transfer=protection == "transfer",
            protect_raft_wal=protection == "transfer",
            data_voters=data_voters,
            automatic_split_bytes=32 * 1024 if transition == "split" else None,
        )
        try:
            with secondary_index_recovery(cluster, work):
                if transition == "split":
                    _exercise_relational_split(cluster)
                else:
                    _exercise_relational_merge(cluster)
        finally:
            cluster.stop()


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            automatic_split_bytes=32 * 1024,
            protect_quepaxa_replica=True,
            owner_volume=True,
            data_voters=n,
            test_id="quepaxa" if n == 3 else "quepaxa-five",
        )
        for n in (3, 5)
    ],
    indirect=True,
)
def test_encrypted_quepaxa_relational_split_recovers_index(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster, secondary_index_recovery
) -> None:
    with secondary_index_recovery(three_by_three_backup_cluster):
        _exercise_relational_split(three_by_three_backup_cluster)


def _exercise_relational_split(cluster):
    table = f"relational_split_{time.time_ns()}"
    schema = _indexed_body_with_payload_schema()
    rows = {
        f"row:{index:03d}": {
            "body": "indexed_" + secrets.token_hex(24),
            "payload": hashlib.shake_256(str(index).encode()).hexdigest(1024),
        }
        for index in range(96)
    }

    with requests.Session() as session:
        _create_full_roster_table(
            cluster, session, table, {"num_shards": 1, "schema": schema}
        )
        initial = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert initial is not None, cluster.debug_logs()
        url = f"{cluster.data_api_urls[0]}/tables/{table}"
        schema_version = _check_response(session.get(url, timeout=10))["schema"][
            "version"
        ]
        written = session.post(
            f"{url}/rows/mutate",
            json={
                "schema_version": schema_version,
                "mutations": [
                    {"key": key, "expected_version": "0", "row": row}
                    for key, row in rows.items()
                ],
                "sync_level": "write",
            },
            timeout=30,
        )
        assert written.status_code == 201, written.text
        split = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=180,
        )
        assert split is not None, cluster.debug_logs()
        assert split[0] == initial[0] and initial[1] < split[1]

        _verify_cold_index_transition(
            cluster, session, table, schema_version, split, rows
        )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            protect_quepaxa_replica=True,
            owner_volume=True,
            data_voters=n,
            test_id="quepaxa" if n == 3 else "quepaxa-five",
        )
        for n in (3, 5)
    ],
    indirect=True,
)
def test_encrypted_quepaxa_relational_merge_recovers_index(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster, secondary_index_recovery
) -> None:
    with secondary_index_recovery(three_by_three_backup_cluster):
        _exercise_relational_merge(three_by_three_backup_cluster)


def _exercise_relational_merge(cluster):
    table = f"relational_merge_{time.time_ns()}"
    rows = {
        key: {
            "body": "indexed_" + secrets.token_hex(24),
            "payload": "row_" + secrets.token_hex(24),
        }
        for key in ("0:large", "0:small", "8:base", "z:untouched")
    }
    rows["0:large"]["payload"] += "x" * (2 * 1024 * 1024)
    _exercise_online_document_merge(
        cluster,
        table_name=table,
        schema=_indexed_body_with_payload_schema(),
        documents=rows,
    )
    merged = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=2),
        timeout_s=90,
    )
    assert merged is not None, cluster.debug_logs()
    with requests.Session() as session:
        url = f"{cluster.data_api_urls[0]}/tables/{table}"
        schema_version = _check_response(session.get(url, timeout=10))["schema"][
            "version"
        ]
        _assert_indexed_relational_rows(cluster, session, table, schema_version, rows)

        _verify_cold_index_transition(
            cluster, session, table, schema_version, merged, rows
        )


def _audit_sealed_text_indexes(binary, work, primary, owner, ring, segments):
    scripts = REPO_ROOT.parent / "scripts"
    inventory = work / "sealed-indexes.json"
    profiles = work / "sealed-index-profiles.json"
    profiles.write_text(json.dumps({"original": {"keyring": str(ring)}}))
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            scripts / "collect_vector_inventory.py",
            "--sealed-indexes",
            "--antfly",
            binary,
            "--primary",
            primary,
            "--owner",
            owner,
            "--keyring",
            ring,
            "--recovery-profile",
            "original",
        ],
        capture_output=True,
        timeout=90,
    )
    assert result.returncode == 0, result.stderr
    copies = json.loads(result.stdout)["copies"]
    assert {
        Path(row["path"]) for row in copies if row.get("kind") == "text_segment"
    } == {p.resolve() for p in segments}
    assert {
        row["lsm_scope"]
        for row in copies
        if row["format"] == "directory_index_checkpoint"
    } == {"text_catalog", "text_wal"}
    inventory.write_bytes(result.stdout)
    command = [
        sys.executable,
        "-B",
        scripts / "verify_retained_backup_keys.py",
        inventory,
        "--antfly",
        binary,
        "--keyring-profiles",
        profiles,
        "--directory-envelope-root",
        primary.parent,
        "--retiring-key",
        "table-original",
        "--require-key-descriptors",
    ]
    verified = subprocess.run(command, capture_output=True, timeout=90)
    assert verified.returncode == 1, (verified.stderr, verified.stdout[:600])
    report = json.loads(verified.stdout)
    assert {row["ref"]: row["status"] for row in report["copies"]} == dict.fromkeys(
        (row["ref"] for row in copies), "requires_key"
    )
    receipts = {row["ref"]: row for row in report["copies"]}
    for row in copies:
        if row["format"] == "directory_index_checkpoint":
            manifest_digest = file_sha256(Path(row["path"]) / "manifest.bin").hex()
            assert row["manifest_sha256"] == manifest_digest
            assert receipts[row["ref"]]["manifest_sha256"] == manifest_digest
    _check_voter_fleet(inventory, [primary.parent], report, ["table-original"], 1)
    inventory.write_text(
        json.dumps(
            dict(
                version=1,
                copies=[row for row in copies if row.get("lsm_scope") != "text_wal"],
            )
        )
    )
    missing = subprocess.run(command, capture_output=True, timeout=90)
    assert missing.returncode == 2
    (coverage,) = json.loads(missing.stdout)["directory_envelope_coverage"]
    assert coverage["reason"] == "incomplete_secondary_inventory"


@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize(
    ("storage_mode", "fail_over_restore", "replace_live"),
    [
        pytest.param("document", False, False, id="document"),
        pytest.param("relational", False, False, id="relational"),
        pytest.param("document", True, False, id="document-restore-failover"),
        pytest.param("relational", True, False, id="relational-restore-failover"),
        pytest.param("document", False, True, id="document-data-key-rotation"),
        pytest.param("relational", True, True, id="relational-data-key-rotation"),
    ],
)
def test_quepaxa_encrypted_replica_survives_cold_restart(
    native_archive_workspace, monkeypatch, storage_mode, fail_over_restore, replace_live
):
    tmp_path, recovery_path, verify_recovery = native_archive_workspace

    def write_keyring(name, key_id="journal"):
        path = tmp_path / name
        path.touch(mode=0o600)
        path.write_text(
            json.dumps(
                {
                    "active": key_id,
                    "keys": [{"id": key_id, "key": secrets.token_hex(32)}],
                }
            )
        )
        return path

    ring = write_keyring("journal.json")
    metadata_ring = write_keyring("metadata.json")
    next_metadata_ring = write_keyring("metadata-next.json", "metadata-next")
    wrong_ring = write_keyring("wrong.json")
    data_ring = write_keyring("data-projection.json", "projection")
    wrong_data = write_keyring("wrong-projection.json", "projection")
    primary_ring = write_keyring("table-primary.json", "table-original")
    wrong_primary = write_keyring("wrong-primary.json", "table-original")
    next_primary_ring = write_keyring("table-primary-next.json", "table-next")
    snapshot_ring = write_keyring("data-snapshot.json", "transfer")
    journal_keyring = "ANTFLY_QUEPAXA_WAL_KEYRING"
    metadata_keyring = "ANTFLY_QUEPAXA_METADATA_KEYRING"
    data_keyring = "ANTFLY_QUEPAXA_DATA_KEYRING"
    primary_keyring = "ANTFLY_QUEPAXA_PRIMARY_KEYRING"
    snapshot_keyring = "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"
    snapshot_scope = "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"
    monkeypatch.setenv(journal_keyring, str(ring))
    monkeypatch.setenv(metadata_keyring, str(metadata_ring))
    monkeypatch.setenv(data_keyring, str(data_ring))
    monkeypatch.setenv(primary_keyring, str(primary_ring))
    monkeypatch.setenv(snapshot_keyring, str(snapshot_ring))
    monkeypatch.setenv(snapshot_scope, secrets.token_hex(16))
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    cluster = ThreeByThreeBackupCluster(binary, backend="quepaxa", root_parent=tmp_path)
    try:
        if verify_recovery:
            _assert_archive_cluster_device(tmp_path, cluster)
        table = f"encrypted_journal_{time.time_ns()}"
        marker = "quepaxa-private-" + secrets.token_hex(32)
        text_term = "privateterm" + secrets.token_hex(16)
        row = {"body": marker}
        if storage_mode == "document":
            row["content"] = text_term
        documents = {"retained": row}
        if replace_live:
            # Spread distinct values across the byte keyspace and include
            # keys on both sides of the original probe in lexical order.
            for index in range(32):
                key = f"{index:02x}-row" if index < 16 else f"z-{index:02x}"
                fields = {"body": secrets.token_hex(32)}
                if storage_mode == "document":
                    fields["content"] = secrets.token_hex(32)
                documents[key] = fields
        markers = [
            marker
            for fields in documents.values()
            for marker in _retained_row_markers(fields)
        ]
        definition = {"num_shards": 1}
        if storage_mode == "relational":
            definition["schema"] = _indexed_body_schema()
        with requests.Session() as session:
            _create_cluster_table_when_admitted(cluster, session, table, definition)
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90.0,
            )
            assert topology is not None, cluster.debug_logs()
            (group,) = topology[1]
            if storage_mode == "relational":
                url = f"{cluster.data_api_urls[0]}/tables/{table}"
                schema_version = _check_response(session.get(url, timeout=10))[
                    "schema"
                ]["version"]
                response = session.post(
                    f"{url}/rows/mutate",
                    json={
                        "schema_version": schema_version,
                        "mutations": [
                            {"key": key, "expected_version": "0", "row": fields}
                            for key, fields in documents.items()
                        ],
                        "sync_level": "write",
                    },
                    timeout=30,
                )
                assert response.status_code == 201, response.text
            else:
                _batch_cluster_docs_when_writable(
                    cluster, session, table, inserts=documents
                )

            def query_probe(url, *, json):
                # Cold quorum admission can outlast one probe. Only read-only
                # queries may be repeated by the enclosing readiness poll.
                try:
                    return session.post(url, json=json, timeout=3)
                except requests.Timeout:
                    return None

            def search_retained(api_url):
                response = query_probe(
                    f"{api_url}/tables/{table}/query",
                    json={
                        "full_text_search": {
                            "match": {"field": "content", "text": text_term}
                        },
                        "limit": 5,
                    },
                )
                if response is None or response.status_code in (404, 409, 503):
                    return False
                results = _check_response(response)["responses"]
                return any(
                    hit["_id"] == "retained"
                    for result in results
                    for hit in result.get("hits", {}).get("hits", [])
                )

            if storage_mode == "document":
                for api_url in cluster.data_api_urls:
                    assert wait_until(
                        lambda: search_retained(api_url), timeout_s=30.0
                    ), cluster.debug_logs()

            def read_retained(api_url):
                if storage_mode == "document":
                    return _lookup_doc_from_url(session, api_url, table, "retained")
                response = query_probe(
                    f"{api_url}/tables/{table}/rows/query",
                    json={
                        "schema_version": schema_version,
                        "index": "by_body",
                        "fields": ["body"],
                        "limit": 1,
                        "lower": {"values": [marker]},
                        "upper": {"values": [marker]},
                    },
                )
                if response is None or response.status_code in (404, 409, 503):
                    return None
                assert response.status_code == 200, response.text
                rows = [json.loads(line) for line in response.text.splitlines()]
                return rows[0]["row"] if rows else None

            catalog_id = (1 << 63) | 1
            catalog_kind = int.from_bytes(b"AFMCATL1", "big")
            scope = cluster.catalog_incarnation.encode().hex()

            verify_key = partial(_verify_directory_key, binary)

            for node in range(1, 4):
                root = cluster.root / f"metadata-{node}-replicas"
                for relative_path, purpose, keyring in (
                    ("wal", "quepaxa-wal", ring),
                    (
                        "metadata/metadata-apply-store",
                        "quepaxa-metadata",
                        metadata_ring,
                    ),
                ):
                    owner = f"{purpose}/{scope}/{catalog_kind}/{catalog_id}/1/{node}"
                    verify_key(root / relative_path, owner, keyring)

            cluster.metadata_procs[0].kill()
            cluster.metadata_procs[0].wait(timeout=10)
            recovery_command = debuggable_command(
                cluster._metadata_command(1, recover=True)
            )

            def assert_recovery_rejected(env, command=recovery_command):
                rejected = subprocess.run(
                    command,
                    env=env,
                    cwd=REPO_ROOT,
                    capture_output=True,
                    timeout=10,
                )
                assert rejected.returncode > 0, rejected.stderr.decode(errors="replace")

            for variable in (journal_keyring, metadata_keyring):
                env = dict(cluster.process_env)
                del env[variable]
                assert_recovery_rejected(env)
                env[variable] = str(wrong_ring)
                assert_recovery_rejected(env)

            projection = (
                cluster.root
                / "metadata-1-replicas"
                / "metadata"
                / "metadata-apply-store"
            )
            segments = list((projection / "wal").glob("*.log"))
            assert segments
            assert all(
                not contains_marker(path, (table.encode(),)) for path in segments
            )
            retained_projection = projection.with_name("retained-projection")
            projection.rename(retained_projection)
            try:
                assert_recovery_rejected(cluster.process_env)
                assert not projection.exists()
            finally:
                retained_projection.rename(projection)

            owner = f"quepaxa-metadata/{scope}/{catalog_kind}/{catalog_id}/1/1"
            rewrapped = subprocess.run(
                [
                    binary,
                    "storage",
                    "rewrap-directory-primary",
                    projection,
                    owner,
                    metadata_ring,
                    next_metadata_ring,
                ],
                capture_output=True,
                timeout=10,
            )
            assert rewrapped.returncode == 0, rewrapped.stderr.decode(errors="replace")
            assert_recovery_rejected(cluster.process_env)
            # Only voter one was rewrapped. A later restore can stop either
            # of the other catalog voters and must reopen its original disk.
            for node in (2, 3):
                cluster.voter_consensus_keyrings[node] = {
                    metadata_keyring: str(metadata_ring)
                }
            cluster.process_env[metadata_keyring] = str(next_metadata_ring)
            cluster.restart_crashed_node(metadata=True, index=0)

            for process in cluster.data_procs:
                process.kill()
            for process in cluster.data_procs:
                process.wait(timeout=10)

            primary_stores = []
            original_store_ids = set()
            session_store_ids = {}
            inventory_args = []
            applications = set()
            receipts = {}
            for node in range(4, 7):
                root = cluster.root / f"data-{node}-replicas"
                journal = root / f"group-{group}" / f"node-{node}" / "wal"
                assert (journal / "directory.key").is_file()
                assert (journal / "wal.protection").is_file()
                projection = root / "data-apply-groups" / f"group-{group}"
                identity = (root / "root_identity.checkpoint").read_bytes()
                assert identity.startswith(b"AFROOTI1") and len(identity) == 32
                owner = f"antfly/data-raft/apply/v1/{identity[12:28].hex()}"
                cursor = (journal.parent / "quepaxa-applied.v1").read_bytes()
                app, _ = applied_checkpoint(cursor, group, allow_restored=False)
                applications.add(app)
                inventory_args.extend(
                    [
                        "--voter",
                        str(node),
                        root,
                        identity[12:28].hex(),
                        "wal",
                        "data",
                        "primary",
                    ]
                )
                for path, member, profile, keyring in (
                    (
                        journal,
                        f"quepaxa-wal/{scope}/{app}/{group}/1/{node}",
                        "wal",
                        ring,
                    ),
                    (root / "data-apply-store", owner + "/root", "data", data_ring),
                    (projection, f"{owner}/group-{group}", "data", data_ring),
                ):
                    receipts[path / "directory.key"] = (
                        profile,
                        verify_key(
                            path,
                            member,
                            keyring,
                            "projection" if profile == "data" else "journal",
                        ),
                    )
                stores = (
                    *_table_directory_stores(root, group, identity),
                    _session_directory(root, identity),
                )
                primary = stores[0][0]
                primary_stores.append(stores)
                for path, directory_owner in stores:
                    receipt = verify_key(
                        path, directory_owner, primary_ring, "table-original"
                    )
                    receipts[path / "directory.key"] = ("primary", receipt)
                    original_store_ids.add(receipt["store_id"])
                    if path.name == "api-transaction-sessions":
                        session_store_ids[node] = receipt["store_id"]
                if storage_mode == "document":
                    verify_text_segments(cluster.cli_binary, *stores[0], primary_ring)
                for store in (journal, projection, primary):
                    assert list((store / "wal").glob("*.log")), store
                _assert_markers_absent(root, markers)

            (application,) = applications
            manifest = json.loads(
                subprocess.check_output(
                    [
                        sys.executable,
                        "-B",
                        REPO_ROOT.parent / "scripts/collect_quepaxa_data_inventory.py",
                        "--incarnation",
                        cluster.catalog_incarnation,
                        "--members",
                        "4",
                        "5",
                        "6",
                        "--shard",
                        str(group),
                        str(application),
                        "1",
                        *inventory_args,
                    ],
                    timeout=30,
                )
            )
            envelopes = [
                item for item in manifest["copies"] if item["format"] == "directory_key"
            ]
            assert len(envelopes) == len(receipts) == 18
            _assert_independent_journals(manifest["copies"])
            _assert_replica_wal_controls(manifest["copies"])
            if storage_mode == "document":
                verify_text_inventory(
                    [stores[0][0] for stores in primary_stores], manifest["copies"]
                )
            for copy_row in envelopes:
                profile, receipt = receipts.pop(Path(copy_row["path"]))
                assert copy_row["recovery_profile"] == profile
                assert copy_row["owner"] == receipt["key_dependency"]["member"]
                assert copy_row["sha256"] == receipt["sha256"]

            data_command = debuggable_command(cluster._data_command(0))
            env = {**cluster.process_env, data_keyring: str(wrong_data)}
            assert_recovery_rejected(env, data_command)
            for variable in (data_keyring, snapshot_keyring, snapshot_scope):
                del env[variable]
            assert_recovery_rejected(env, data_command)

            for index in range(3):
                cluster.restart_crashed_node(metadata=False, index=index)
            for api_url in cluster.data_api_urls:
                assert wait_until(
                    lambda: read_retained(api_url),
                    ready_when=lambda found: (
                        found is not None and found.get("body") == marker
                    ),
                    timeout_s=30.0,
                ), cluster.debug_logs()
                if storage_mode == "document":
                    assert wait_until(
                        lambda: search_retained(api_url), timeout_s=30.0
                    ), cluster.debug_logs()
            backup_root = cluster.root / "before-rewrap"
            backup_id = "before-rewrap"
            repository = {
                "backup_id": backup_id,
                "location": _file_location(backup_root),
                "connection": BACKUP_CONNECTION,
            }
            backup = _create_native_archive(
                cluster,
                session,
                {**repository, "format": "native", "table_names": [table]},
            )
            assert backup["status"] == "completed", backup
            aggregate = json.loads(
                (backup_root / f"{backup_id}-cluster-metadata.json").read_text()
            )
            (entry,) = aggregate["tables"]
            manifest = json.loads(
                (backup_root / f"{entry['table_backup_id']}-metadata.json").read_text()
            )
            (shard,) = manifest["shards"]
            archived = backup_root / shard["snapshot_path"] / "primary-lsm"
            archived_envelope = (archived / "directory.key").read_bytes()
            _assert_markers_absent(archived, markers)
            (archive_owner,) = [
                owner
                for (primary, owner), _, _ in primary_stores
                if (primary / "directory.key").read_bytes() == archived_envelope
            ]
            if replace_live:
                exported = cluster.root / "protected-native.afe"
                transport_key = write_keyring("inspection-transport.json", "inspection")
                subprocess.run(
                    [
                        binary,
                        "backup",
                        "--export-existing",
                        "--backup-id",
                        entry["table_backup_id"],
                        "--location",
                        repository["location"],
                        "--out",
                        exported,
                        "--keyring",
                        transport_key,
                        "--cipher",
                        "aes256-gcm",
                    ],
                    cwd=cluster.root,
                    capture_output=True,
                    check=True,
                    timeout=30,
                )

                def inspect_native(*args):
                    return json.loads(
                        subprocess.check_output(
                            [
                                binary,
                                "backup",
                                "inspect",
                                "--input",
                                exported,
                                "--keyring",
                                transport_key,
                                "--staging-dir",
                                exported,
                                *args,
                            ],
                            cwd=cluster.root,
                            timeout=30,
                        )
                    )

                inspection = inspect_native()
                assert inspection["source"]["format"] == "native", inspection
                completeness = inspection["completeness"]
                assert not completeness["scan_complete"], inspection
                assert not completeness["counts_complete"], inspection
                assert completeness["failure_code"] == "native_checkpoint_key_required"

                owners = cluster.root / "native-primary-owners.json"

                def inspect_as(owner, ring):
                    owners.write_text(
                        json.dumps(
                            {
                                "version": 1,
                                "shards": [
                                    {"group_id": shard["group_id"], "owner": owner}
                                ],
                            }
                        )
                    )
                    return inspect_native(
                        "--native-primary-owners",
                        owners,
                        "--native-primary-keyring",
                        ring,
                    )

                for owner, ring in [
                    (archive_owner + "/other", primary_ring),
                    (archive_owner, wrong_primary),
                ]:
                    rejected = inspect_as(owner, ring)
                    assert not rejected["completeness"]["scan_complete"], rejected
                    assert not rejected["completeness"]["counts_complete"], rejected
                    assert rejected["completeness"]["failure_code"] == (
                        "native_checkpoint_key_invalid"
                    ), rejected
                inspection = inspect_as(archive_owner, primary_ring)
                assert inspection["completeness"]["scan_complete"], inspection
                assert inspection["completeness"]["counts_complete"], inspection
                assert inspection["inventory"]["shards"] == 1, inspection
                assert inspection["inventory"]["documents"] == len(documents), (
                    inspection
                )
                wrapping = inspection["source"]["archive_protection"]
                ciphertext_sha256 = file_sha256(exported).hex()
                assert wrapping["ciphertext_sha256"] == ciphertext_sha256
                assert wrapping["ciphertext_size_bytes"] == exported.stat().st_size
                assert wrapping["wrapping_key_id"] == "inspection"
                (primary,) = inspection["source"]["native_primary_protection"]
                assert (
                    primary["export_receipt_verified"]
                    == (archived.parent / "backup-seal-receipt.json").is_file()
                ), inspection
                assert wrapping["cipher"] == "aes256-gcm"
                assert primary["group_id"] == shard["group_id"]
                assert primary["wrapping_key_id"] == "table-original"
                assert (
                    primary["envelope_sha256"]
                    == hashlib.sha256(archived_envelope).hexdigest()
                )
                assert primary["envelope_cipher"] == "aes256-gcm"
                for evidence, role, scope, member, recovery in (
                    (
                        wrapping,
                        "backup_stream",
                        "antfly/backup-stream-key/v1",
                        wrapping["stream_id"],
                        "restore_and_read",
                    ),
                    (
                        primary,
                        "directory",
                        "antfly/directory-primary-key/v1",
                        archive_owner,
                        "cold_reopen_and_read",
                    ),
                ):
                    assert evidence["key_dependency"] == {
                        "version": 1,
                        "scope": scope,
                        "role": role,
                        "member": member,
                        "revision": 1,
                        "key_reference": evidence["wrapping_key_id"],
                        "key_version": None,
                        "cipher": evidence["envelope_cipher"],
                        "recovery": recovery,
                    }
                ciphers = primary["checkpoint_ciphers"]
                assert ciphers["manifest_cipher"] == "aes256-gcm"
                assert ciphers["aes256_gcm_runs"] == len(
                    list((archived / "runs").glob("*.tbl"))
                )

                if storage_mode == "document":
                    captured_text = archived.parent / "indexes" / "full_text_index_v0"
                    segments = list((captured_text / "segments").glob("*.seg"))
                    assert segments
                    catalog_files = sum(
                        int((captured_text / directory / "manifest.bin").is_file())
                        + len(list((captured_text / directory / "runs").glob("*.tbl")))
                        for directory in ("index", "wal")
                    )
                    _audit_sealed_text_indexes(
                        binary,
                        cluster.root,
                        archived.resolve(),
                        archive_owner,
                        primary_ring,
                        segments,
                    )
                    projection_cipher_counts = primary["projection_ciphers"]
                    assert projection_cipher_counts["aes256_gcm_artifacts"] == (
                        len(segments) + catalog_files
                    ), inspection
                    assert projection_cipher_counts["wal_extents"] == 0, inspection

                inventory = cluster.root / "native-primary-retention.json"
                inventory.write_text(
                    json.dumps(
                        {
                            "version": 1,
                            "copies": [
                                {
                                    "ref": "retained-native:1",
                                    "format": "native_primary_afe",
                                    "path": exported.name,
                                    "sha256": ciphertext_sha256,
                                    "native_primary_owners": [
                                        {
                                            "group_id": shard["group_id"],
                                            "owner": archive_owner,
                                        }
                                    ],
                                }
                            ],
                        }
                    )
                )
                audit_command = [
                    sys.executable,
                    REPO_ROOT.parent / "scripts" / "verify_retained_backup_keys.py",
                    inventory,
                    "--antfly",
                    binary,
                    "--staging-dir",
                    cluster.root,
                    "--require-key-descriptors",
                    "--archive-keyring",
                    transport_key,
                    "--directory-keyring",
                    primary_ring,
                ]

                def audit_retirement(flag, value):
                    result = subprocess.run(
                        [*audit_command, flag, value],
                        cwd=cluster.root,
                        capture_output=True,
                        timeout=30,
                    )
                    assert result.returncode == 1, result.stdout.decode(
                        errors="replace"
                    )
                    (retained,) = json.loads(result.stdout)["copies"]
                    assert retained["key_dependency"] == wrapping["key_dependency"]
                    assert retained["native_primaries"] == [primary], retained
                    return retained

                retained = audit_retirement("--retiring-key", "table-original")
                assert retained["status"] == "requires_key", retained
                assert retained["scope"] == "archive_and_native_primary_wrapping_keys"
                cipher_audit = audit_retirement(
                    "--retiring-archive-cipher", "aes256-gcm"
                )
                assert cipher_audit["status"] == "uses_retiring_archive_cipher", (
                    cipher_audit
                )
                assert cipher_audit["matched_archive_ciphers"] == ["aes256-gcm"]

            for index, stores in enumerate(primary_stores):
                process = cluster.data_procs[index]
                process.kill()
                process.wait(timeout=10)
                survivor = cluster.data_api_urls[(index + 1) % 3]
                assert wait_until(
                    lambda: read_retained(survivor),
                    ready_when=lambda found: (
                        found is not None and found.get("body") == marker
                    ),
                    timeout_s=30,
                ), cluster.debug_logs()

                for path, directory_owner in stores:
                    before = verify_key(
                        path, directory_owner, primary_ring, "table-original"
                    )
                    for _ in range(2):
                        result = subprocess.run(
                            [
                                binary,
                                "storage",
                                "rewrap-directory-primary",
                                path,
                                directory_owner,
                                primary_ring,
                                next_primary_ring,
                            ],
                            capture_output=True,
                            timeout=10,
                        )
                        assert result.returncode == 0, result.stderr.decode(
                            errors="replace"
                        )
                    after = verify_key(
                        path, directory_owner, next_primary_ring, "table-next"
                    )
                    assert after["sha256"] != before["sha256"]
                    for field in ("store_id", "index_format", "required_wal_cipher"):
                        assert after[field] == before[field]
                    verify_key(path, directory_owner, primary_ring, None)
                cluster.process_env[primary_keyring] = str(next_primary_ring)
                cluster.restart_crashed_node(metadata=False, index=index)
                assert wait_until(
                    lambda: read_retained(cluster.data_api_urls[index]),
                    ready_when=lambda found: (
                        found is not None and found.get("body") == marker
                    ),
                    timeout_s=30,
                ), cluster.debug_logs()

            assert (archived / "directory.key").read_bytes() == archived_envelope
            verify_key(archived, archive_owner, primary_ring, "table-original")
            verify_key(archived, archive_owner, next_primary_ring, None)

            if not replace_live:
                _delete_cluster_table_and_observe(cluster, session, table, *topology)
            next_only = json.loads(next_primary_ring.read_text())
            recovery_ring = {
                **next_only,
                "keys": next_only["keys"]
                + json.loads(primary_ring.read_text())["keys"],
            }

            def replace_keyring(contents):
                candidate = next_primary_ring.with_suffix(".pending")
                candidate.touch(mode=0o600)
                candidate.write_text(json.dumps(contents))
                candidate.replace(next_primary_ring)

            waiting_job = None
            offline_metadata = None

            def verify_pending_publication():
                for base in cluster.data_api_urls:
                    response = session.get(f"{base}/tables/{table}", timeout=5)
                    if replace_live:
                        current = _check_response(response)
                        assert int(current["table_id"]) == topology[0], current
                        assert read_retained(base)["body"] == marker
                    else:
                        assert response.status_code == 404, response.text

            def supply_historical_key_after_rejection(read_job, terminal, owner_index):
                nonlocal waiting_job, offline_metadata

                def wait_for_key_rejection(after_attempt):
                    def missing_key_observed():
                        job = read_job()
                        assert job is None or job["phase"] not in terminal, job
                        if (
                            job
                            and job["phase"] == "running"
                            and job["attempt_id"] > after_attempt
                            and job.get("error")
                            == "NativeBackupRestoreKeyringUnavailable"
                        ):
                            return job
                        return None

                    job = wait_until(
                        missing_key_observed, timeout_s=45, interval_s=0.25
                    )
                    assert job, cluster.debug_logs()
                    return job

                waiting_job = wait_for_key_rejection(0)
                verify_pending_publication()
                if fail_over_restore:
                    owner = cluster.metadata_procs[owner_index]
                    owner.kill()
                    owner.wait(timeout=10)
                    offline_metadata = owner_index
                    recovered_job = wait_for_key_rejection(waiting_job["attempt_id"])
                    assert recovered_job["job_id"] == waiting_job["job_id"], (
                        recovered_job
                    )
                    waiting_job = recovered_job
                    verify_pending_publication()
                replace_keyring(recovery_ring)

            try:
                restored = _restore_fresh_tables(
                    cluster,
                    session,
                    repository,
                    request_key="rewrapped-table-recovery",
                    before_wait=supply_historical_key_after_rejection,
                    restore_mode="overwrite" if replace_live else "fail_if_exists",
                )
                assert waiting_job is not None
                assert restored["attempt_id"] == waiting_job["attempt_id"], restored
                assert "error" not in restored, restored
                assert restored["result"]["committed_table_count"] == 1, restored
                if offline_metadata is not None:
                    cluster.restart_crashed_node(metadata=True, index=offline_metadata)
                assert wait_until(
                    lambda: cluster.refresh_table_identity(table), timeout_s=30
                ), cluster.debug_logs()
                restored_topology = wait_until(
                    lambda: cluster.fully_replicated_topology(table, shard_count=1),
                    timeout_s=90,
                )
                assert restored_topology is not None, cluster.debug_logs()
                assert restored_topology[0] != topology[0]
                assert restored_topology[1].isdisjoint(topology[1])
            finally:
                replace_keyring(next_only)

            for process in cluster.data_procs:
                process.kill()
            for process in cluster.data_procs:
                process.wait(timeout=10)
            (restored_group,) = restored_topology[1]
            replacement_store_ids = set()
            live_stores = {}
            retirement_copies = []
            retirement_roots = [archived.resolve().parent]

            def record_directory_key(ref, path, owner, profile, digest):
                retirement_copies.append(
                    {
                        "ref": ref,
                        "format": "directory_key",
                        "path": str((path / "directory.key").resolve()),
                        "owner": owner,
                        "recovery_profile": profile,
                        "sha256": digest,
                    }
                )

            record_directory_key(
                "retained-primary",
                archived,
                archive_owner,
                "historical",
                hashlib.sha256(archived_envelope).hexdigest(),
            )
            for node in range(4, 7):
                root = cluster.root / f"data-{node}-replicas"
                identity = (root / "root_identity.checkpoint").read_bytes()
                session_directory = _session_directory(root, identity)
                stores = (
                    session_directory,
                    *_table_directory_stores(root, restored_group, identity),
                )
                # Check the whole stopped replica, including any predecessor
                # groups, restore staging and change journals still on disk.
                _assert_markers_absent(root, markers)
                if storage_mode == "document":
                    verify_text_segments(
                        cluster.cli_binary, *stores[1], next_primary_ring
                    )
                retirement_roots.extend(
                    [session_directory[0].resolve(), stores[1][0].resolve()]
                )
                for decoder in sorted(
                    stores[1][0].parent.glob("table-db.restore-source-*")
                ):
                    key = decoder / "directory.key"
                    if not key.exists():
                        continue
                    assert key.read_bytes() == archived_envelope
                    proof = verify_key(
                        decoder, archive_owner, primary_ring, "table-original"
                    )
                    record_directory_key(
                        f"retained-decoder-{node}-{decoder.name}",
                        decoder,
                        archive_owner,
                        "historical",
                        proof["sha256"],
                    )
                    retirement_roots.append(decoder.resolve())
                for path, directory_owner in stores:
                    receipt = verify_key(
                        path, directory_owner, next_primary_ring, "table-next"
                    )
                    verify_key(path, directory_owner, primary_ring, None)
                    if path == session_directory[0]:
                        assert receipt["store_id"] == session_store_ids[node]
                    replacement_store_ids.add(receipt["store_id"])
                    live_stores.setdefault(node, {})[f"voter-{node}-{path.name}"] = (
                        path,
                        directory_owner,
                        next_primary_ring,
                    )
                    record_directory_key(
                        f"voter-{node}-{path.name}",
                        path,
                        directory_owner,
                        "successor",
                        receipt["sha256"],
                    )
            assert len(original_store_ids) == len(replacement_store_ids) == 9
            # Sessions belong to the issuing node and survive table replacement.
            assert original_store_ids & replacement_store_ids == set(
                session_store_ids.values()
            )
            if replace_live:
                inventory = tmp_path / "directory-retention.json"
                # Rotate only the outer wrapping key. Re-open and inspect
                # the candidate before replacing the disposable archive.
                replacement = write_keyring("inspection-next.json", "inspection-next")
                candidate = exported.with_suffix(".rewrapped.afe")
                subprocess.run(
                    [
                        binary,
                        "backup",
                        "rewrap",
                        "--input",
                        exported,
                        "--out",
                        candidate,
                        "--keyring",
                        transport_key,
                        "--new-keyring",
                        replacement,
                    ],
                    cwd=cluster.root,
                    capture_output=True,
                    check=True,
                    timeout=30,
                )
                successor = json.loads(
                    subprocess.check_output(
                        [
                            binary,
                            "backup",
                            "inspect",
                            "--input",
                            candidate,
                            "--keyring",
                            replacement,
                            "--native-primary-owners",
                            owners,
                            "--native-primary-keyring",
                            primary_ring,
                            "--staging-dir",
                            cluster.root,
                        ],
                        cwd=cluster.root,
                        timeout=30,
                    )
                )
                assert successor["completeness"]["scan_complete"], successor
                assert successor["source"]["native_primary_protection"] == [primary]
                outer = successor["source"]["archive_protection"]
                assert outer["wrapping_key_id"] == "inspection-next"
                assert outer["key_dependency"] == {
                    **wrapping["key_dependency"],
                    "key_reference": "inspection-next",
                    "cipher": outer["envelope_cipher"],
                }
                assert outer["stream_id"] == wrapping["stream_id"]
                assert outer["ciphertext_sha256"] != ciphertext_sha256
                candidate.replace(exported)
                ciphertext_sha256 = outer["ciphertext_sha256"]
                # The exported archive and the retained directory contain
                # the same historical envelope. Count both retained copies.
                retirement_copies.insert(
                    1,
                    {
                        "ref": "retained-native:1",
                        "format": "native_primary_afe",
                        "path": str(exported.resolve()),
                        "sha256": ciphertext_sha256,
                        "native_primary_owners": [
                            {"group_id": shard["group_id"], "owner": archive_owner}
                        ],
                        "recovery_profile": "transport",
                        "primary_recovery_profile": "historical",
                    },
                )
                consensus_profiles = {
                    "wal": Path(cluster.process_env[journal_keyring]),
                    "data": data_ring,
                }
                for node, members in live_stores.items():
                    root = (cluster.root / f"data-{node}-replicas").resolve()
                    for row, target_root in _restored_consensus_inventory(
                        cluster, root, restored_group, node
                    ):
                        directory = Path(row["path"]).parent
                        profile = row["recovery_profile"]
                        keyring = consensus_profiles[profile]
                        receipt = verify_key(
                            directory,
                            row["owner"],
                            keyring,
                            "journal" if profile == "wal" else "projection",
                        )
                        assert receipt["sha256"] == row["sha256"]
                        retirement_copies.append(row)
                        retirement_roots.append(target_root)
                        members[row["ref"]] = (directory, row["owner"], keyring)
                profiles = tmp_path / "directory-recovery-profiles.json"
                profiles.write_text(
                    json.dumps(
                        {
                            **{
                                role: {"keyring": str(path)}
                                for role, path in consensus_profiles.items()
                            },
                            "transport": {"keyring": str(replacement)},
                            "historical": {"keyring": str(primary_ring)},
                            "successor": {"keyring": str(next_primary_ring)},
                        }
                    )
                )
                monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
                from collect_vector_inventory import ReplicaIndexes
                from recovery.index_controls import secondary_root
                from recovery.retained_inventory import directory_envelope_members

                indexes = ReplicaIndexes(Path(binary), profiles)
                for row in list(retirement_copies):
                    key = Path(row["path"])
                    if row["format"] != "directory_key":
                        continue
                    retirement_copies.extend(standalone_control_inventory(row))
                    if key.parent.name not in ("table-db", "primary-lsm"):
                        continue
                    root = secondary_root(key)
                    if (
                        key.parent.name == "primary-lsm"
                        and not (root / "indexes").is_dir()
                    ):
                        continue
                    cut = directory_envelope_members(root, track_payloads=True)
                    indexes.extend(retirement_copies, cut[2], {root: row})
                    assert directory_envelope_members(root, track_payloads=True) == cut
                indexes.finish()
                command = [
                    sys.executable,
                    "-B",
                    REPO_ROOT.parent / "scripts" / "verify_retained_backup_keys.py",
                    inventory,
                    "--antfly",
                    binary,
                    "--retiring-key",
                    "table-original",
                    "--retiring-key",
                    "inspection",
                    "--require-key-descriptors",
                    "--keyring-profiles",
                    profiles,
                    "--staging-dir",
                    cluster.root,
                ]
                for root in retirement_roots:
                    command.extend(("--directory-envelope-root", root))

                def audit(copies, expected_exit):
                    inventory.write_text(json.dumps({"version": 1, "copies": copies}))
                    result = subprocess.run(command, capture_output=True, timeout=30)
                    report = json.loads(result.stdout) if result.stdout else {}
                    assert result.returncode == expected_exit, (
                        result.returncode,
                        report.get("reason"),
                        [
                            (row.get("ref", row.get("path")), row.get("reason"))
                            for field in ("copies", "directory_envelope_coverage")
                            for row in report.get(field, [])
                            if row.get("status") == "unverified"
                        ],
                        result.stderr,
                    )
                    return report

                full_report = report = audit(retirement_copies, 1)
                receipts = {row["ref"]: row for row in report["copies"]}
                _assert_independent_journals(retirement_copies, receipts)
                _assert_replica_wal_controls(retirement_copies, report)
                observed_spools = set()
                for node, stores in live_stores.items():
                    ref = f"voter-{node}-table-db"
                    table_dir, owner, _ = stores[ref]
                    for scope, spool in receipts[ref].get("restore_spools", {}).items():
                        key = (
                            table_dir.parent
                            / f"table-db.restore-source-{scope}.materializing"
                            / "source.spool.key"
                        )
                        observed_spools.add(key)
                        assert spool["wrapping_key_id"] == "table-next"
                        assert spool["sha256"] == file_sha256(key).hex()
                        assert spool["key_dependency"] == {
                            "version": 1,
                            "role": "restore_spool",
                            "scope": "antfly/restore/spool/key/v1",
                            "member": hashlib.sha256(
                                b"antfly/restore-portable-decoder/v1\0"
                                + bytes.fromhex(scope)
                                + owner.encode()
                            ).hexdigest(),
                            "revision": 1,
                            "key_reference": "table-next",
                            "key_version": None,
                            "cipher": "aes256-gcm",
                            "recovery": "cold_reopen_and_read",
                        }
                        other = f"{int(scope, 16) ^ 1:064x}"
                        rejected = subprocess.run(
                            [
                                binary,
                                "storage",
                                "verify-restore-spool-key",
                                key,
                                owner,
                                other,
                                next_primary_ring,
                            ],
                            capture_output=True,
                            timeout=10,
                        )
                        assert rejected.returncode == 1 and not rejected.stdout, (
                            rejected.stderr
                        )
                # Published restores may already have released both source
                # directories. Every materialization must have an audited key
                # or a durable tombstone for this exact scope.
                work_dirs = {
                    work
                    for node, stores in live_stores.items()
                    for work in stores[f"voter-{node}-table-db"][0].parent.glob(
                        "table-db.restore-source-*.materializing"
                    )
                }
                assert work_dirs
                active = set()
                for work in work_dirs:
                    key = work / "source.spool.key"
                    released = work / "restore-source.released"
                    if key.exists():
                        assert not released.exists()
                        active.add(key)
                    else:
                        decoder = work.with_suffix("")
                        digest = bytes.fromhex(
                            decoder.name.removeprefix("table-db.restore-source-")
                        )
                        assert released.read_bytes() == digest
                        assert (
                            decoder / "restore-source.released"
                        ).read_bytes() == digest
                        assert not (decoder / "directory.key").exists()
                assert observed_spools == active
                assert {
                    entry["ref"]
                    for entry in report["copies"]
                    if entry["status"] == "requires_key"
                } == {
                    row["ref"]
                    for row in retirement_copies
                    if row["ref"].startswith("retained-")
                }
                assert [
                    (root["status"], root["envelope_count"])
                    for root in report["directory_envelope_coverage"]
                ] == [
                    ("verified", 2 if path.name == "table-db" else 1)
                    for path in retirement_roots
                ]
                for store, control in (
                    ("table-db", "wal/index"),
                    ("api-transaction-sessions", "wal.protection"),
                ):
                    missing = f"voter-6-{store}/{control}"
                    report = audit(
                        [row for row in retirement_copies if row["ref"] != missing], 2
                    )
                    assert [
                        row["reason"]
                        for row in report["directory_envelope_coverage"]
                        if row["status"] == "unverified"
                    ] == ["incomplete_primary_wal_controls"]
                report = audit(retirement_copies[1:], 2)
                assert report["directory_envelope_coverage"][0][
                    "unlisted_envelopes"
                ] == [
                    str(
                        archived.resolve().relative_to(retirement_roots[0])
                        / "directory.key"
                    )
                ]
                report = audit(
                    [
                        row
                        for row in retirement_copies
                        if row["ref"] != "voter-6-change_journal"
                    ],
                    2,
                )
                assert [
                    row["unlisted_envelopes"]
                    for row in report["directory_envelope_coverage"]
                    if row.get("unlisted_envelopes")
                ] == [["change_journal/directory.key"]]
            for index in range(3):
                cluster.restart_crashed_node(metadata=False, index=index)
            for api_url in cluster.data_api_urls:
                assert wait_until(
                    lambda: read_retained(api_url),
                    ready_when=lambda found: (
                        found is not None and found.get("body") == marker
                    ),
                    timeout_s=30,
                ), cluster.debug_logs()
                if storage_mode == "document":
                    assert wait_until(lambda: search_retained(api_url), timeout_s=30), (
                        cluster.debug_logs()
                    )
            if replace_live:
                assert wait_until(
                    lambda: (
                        cluster.fully_replicated_topology(table, shard_count=1)
                        == restored_topology
                    ),
                    timeout_s=90,
                ), cluster.debug_logs()
                _assert_group_local_rows(cluster, restored_topology, documents)
                monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
                from recovery.native_primary import group_inventory, rows_digest

                expected = group_inventory(sorted(documents.items()))
                inserts = {"recovery-write": {"body": secrets.token_hex(32)}}
                successor = group_inventory(sorted((documents | inserts).items()))
                _scan_restored_rows(cluster, restored_topology, documents, expected)
                _check_voter_retirement(
                    cluster,
                    inventory,
                    retirement_copies,
                    full_report,
                    retirement_roots,
                    live_stores,
                    profiles,
                    restored_group,
                    table=table,
                    topology=restored_topology,
                    documents=documents,
                    expected=expected,
                    rows_sha256=rows_digest([expected]),
                    successor_rows_sha256=rows_digest([successor]),
                    row_count=expected["row_count"],
                    recover_archive=partial(
                        _recover_retained_native,
                        binary,
                        monkeypatch,
                        recovery_path,
                        replacement,
                        primary_ring,
                        table,
                        documents,
                        [expected],
                        inserts=inserts,
                        relational=storage_mode == "relational",
                        verify_recovery=verify_recovery,
                    ),
                )
    finally:
        cluster.stop()


def test_restored_scan_refreshes_service_identity_per_voter(monkeypatch):
    from types import SimpleNamespace
    from recovery.native_primary import group_inventory

    cluster = SimpleNamespace(
        last_metadata_snapshots=[{"tables": [{"table_id": 1, "name": "physical"}]}],
        data_node_ids=[4, 5],
        data_urls=["http://first", "http://second"],
    )
    attempts = []
    credentials = iter(("first", "retry", "second"))

    def post(_session, _url, *, headers, **options):
        attempts.append(headers["Authorization"])
        assert options["stream"] and not options["allow_redirects"]
        response = requests.Response()
        response.status_code = 503 if len(attempts) == 1 else 200
        response._content = b'{"_id":"a","value":"ok"}\n'
        response._content_consumed = True
        return response

    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setitem(
        globals(),
        "internal_service_headers",
        lambda: {"Authorization": next(credentials)},
    )
    docs = {"a": {"value": "ok"}}
    _scan_restored_rows(cluster, (1, {2}), docs, group_inventory(docs.items()))
    assert attempts == ["first", "retry", "second"]


def _scan_restored_rows(
    cluster, topology, documents, expected, *, group=None, voters=None
):
    """Stream the entire primary keyspace from each voter, without a result limit."""
    from recovery.native_primary import group_inventory

    table_id, groups = topology
    if group is None:
        (group,) = groups
    assert group in groups
    snapshot = cluster.last_metadata_snapshots[0]
    (physical,) = [t["name"] for t in snapshot["tables"] if t["table_id"] == table_id]
    fields = sorted({name for row in documents.values() for name in row})

    def entries(response):
        for line in response.iter_lines():
            row = json.loads(line)
            yield row.pop("_id"), row

    observed = {}
    with requests.Session() as session:
        for node, url in zip(cluster.data_node_ids, cluster.data_urls, strict=True):
            if voters is not None and node not in voters:
                continue
            endpoint = f"{url}/internal/v1/groups/{group}/tables/{quote(physical, safe='')}/documents"

            def scan(endpoint=endpoint):
                try:
                    with session.post(
                        endpoint,
                        headers=internal_service_headers(),
                        json={"fields": fields},
                        timeout=10,
                        stream=True,
                        allow_redirects=False,
                    ) as response:
                        if response.status_code in (409, 503):
                            return None
                        assert response.status_code == 200, response.status_code
                        return group_inventory(entries(response))
                except (requests.ConnectionError, requests.Timeout):
                    return None

            observed[node] = wait_until(scan, timeout_s=30)
            assert observed[node] == expected, (node, group, observed[node], expected)
    if voters is not None:
        assert observed.keys() == voters
    return observed


def _placement_rosters(snapshot, group_ids):
    placed_nodes_by_group = {group_id: set() for group_id in group_ids}
    for intent in snapshot.get("placement_intents", []):
        if not isinstance(intent, dict) or not isinstance(intent.get("record"), dict):
            continue
        record = intent["record"]
        group_id = int(record.get("group_id", 0))
        if group_id in placed_nodes_by_group:
            placed_nodes_by_group[group_id].add(int(record.get("local_node_id", 0)))
    return placed_nodes_by_group


def _restore_rosters(cluster, groups, replica_count):
    rosters = _placement_rosters(cluster.last_metadata_snapshots[0], groups)
    nodes = set(cluster.data_node_ids)
    for voters in rosters.values():
        assert len(voters) == replica_count and voters <= nodes
    if replica_count < len(nodes):
        assert len({frozenset(voters) for voters in rosters.values()}) > 1, rosters
    return rosters


def _range_inventories(cluster, topology, documents):
    from recovery.native_primary import group_inventory

    table_id, groups = topology
    snapshot = cluster.last_metadata_snapshots[0]
    ranges = sorted(
        (r for r in snapshot["ranges"] if r["table_id"] == table_id),
        key=lambda r: r["start_key"],
    )
    assert {r["group_id"] for r in ranges} == groups and len(ranges) == len(groups)
    assert ranges[0]["start_key"] == "" and ranges[-1]["end_key"] is None
    assert all(
        left["end_key"] == right["start_key"] for left, right in zip(ranges, ranges[1:])
    )
    expected = []
    for part in ranges:
        group = part["group_id"]
        inventory = group_inventory(
            (key, documents[key])
            for key in sorted(documents)
            if part["start_key"] <= key
            and (part["end_key"] is None or key < part["end_key"])
        )
        expected.append((group, inventory))
    assert sum(g["row_count"] for _, g in expected) == len(documents)
    return expected


def _verify_voter_ranges(cluster, topology, documents, rosters):
    """Verify every range on its assigned voters, including empty ranges."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.native_primary import rows_digest

        ranges = _range_inventories(cluster, topology, documents)
        for group, inventory in ranges:
            _scan_restored_rows(
                cluster,
                topology,
                documents,
                inventory,
                group=group,
                voters=rosters[group],
            )
        return rows_digest([inventory for _, inventory in ranges])


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            data_voters=6, protect_quepaxa_replica=True, native_archive=True
        )
    ],
    indirect=True,
)
@pytest.mark.parametrize("middle_rows", [11, 0], ids=["populated", "empty-middle"])
def test_quepaxa_native_archive_multi_roster_retirement(
    three_by_three_backup_cluster, native_archive_workspace, monkeypatch, middle_rows
):
    tmp_path, recovery_path, verify_recovery = native_archive_workspace
    monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
    from recovery.native_primary import rows_digest

    cluster = three_by_three_backup_cluster
    if verify_recovery:
        _assert_archive_cluster_device(tmp_path, cluster)
    binary = cluster.cli_binary
    table = "multi_roster_archive"
    cluster._enroll_store_roots()
    documents = {
        f"{prefix}:{i:04d}": {
            "title": secrets.token_hex(24),
            "content": secrets.token_hex(48),
        }
        for prefix in ("0", "8", "z")
        for i in range(middle_rows if prefix == "8" else 11)
    }
    repository = cluster.root / "multi-backup"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 3})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, replica_count=3),
            timeout_s=90,
        )
        assert topology is not None, cluster.debug_logs()
        source = _restore_rosters(cluster, topology[1], 3)
        ranges = _range_inventories(cluster, topology, documents)
        expected = [inventory for _, inventory in ranges]
        assert [item["row_count"] for item in expected] == [11, middle_rows, 11]
        inserts = {
            prefix + ":recovery": {
                "title": secrets.token_hex(24),
                "content": secrets.token_hex(48),
            }
            for prefix in ("0", "8", "z")
        }
        successors = _range_inventories(cluster, topology, documents | inserts)
        # Placement alone can precede a voter opening its encrypted primary.
        # Confirm each assigned voter serves the empty range before starting
        # the cross-shard transaction, including the unpopulated middle range.
        _verify_voter_ranges(cluster, topology, {}, source)
        # Keep a single atomic write across all populated rosters. Allow a
        # full routing convergence window to check every row on uncertainty.
        _batch_cluster_docs_when_writable(
            cluster, session, table, inserts=documents, observation_timeout_s=90
        )
        _verify_voter_ranges(cluster, topology, documents, source)
        backup = _create_native_archive(
            cluster,
            session,
            {
                "backup_id": "multi",
                "connection": BACKUP_CONNECTION,
                "location": _file_location(repository),
                "format": "native",
                "table_names": [table],
            },
        )
        assert backup["status"] == "completed", backup
    ring = Path(cluster.process_env["ANTFLY_QUEPAXA_PRIMARY_KEYRING"])
    retiring = json.loads(ring.read_text())["active"]
    archived, transport = _export_multi_roster_archive(
        cluster, tmp_path, repository, source
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [archived]}))
    digest = file_sha256(inventory).hex()
    scripts = REPO_ROOT.parent / "scripts"
    audit = subprocess.run(
        [
            sys.executable,
            "-B",
            scripts / "verify_retained_backup_keys.py",
            inventory,
            "--antfly",
            binary,
            "--staging-dir",
            tmp_path,
            "--require-key-descriptors",
            "--archive-keyring",
            transport,
            "--directory-keyring",
            ring,
            "--retiring-key",
            retiring,
        ],
        capture_output=True,
        timeout=45,
    )
    assert audit.returncode == 1, (audit.stdout, audit.stderr)
    (tmp_path / "audit.json").write_bytes(audit.stdout)
    probe = {
        "destination_key": "quepaxa-drill",
        "row_count": len(documents),
        "rows_sha256": rows_digest(expected),
        "successor_rows_sha256": rows_digest([item for _, item in successors]),
    }

    def pin(rosters):
        assert len(set().union(*rosters)) == 6
        probe["voter_rosters"] = rosters

    receipt = dict(
        scope_id="archives",
        inventory_sha256=digest,
        **_recover_retained_native(
            binary,
            monkeypatch,
            recovery_path,
            transport,
            ring,
            table,
            documents,
            expected,
            archived,
            data_voters=6,
            inserts=inserts,
            pin_rosters=pin,
            verify_recovery=verify_recovery,
        ),
    )
    identity = "quepaxa-drill"
    issued = _issue_native_receipt(
        binary, inventory, "archives", identity, archived, probe, receipt
    )
    _check_archive_only_retirement(tmp_path, retiring, probe, issued)


def _export_multi_roster_archive(cluster, tmp_path, repository, source):
    """Identify the capture voter from each archived primary envelope."""
    binary = cluster.cli_binary
    (entry,) = json.loads((repository / "multi-cluster-metadata.json").read_text())[
        "tables"
    ]
    backup_id = entry["table_backup_id"]
    manifest = json.loads((repository / f"{backup_id}-metadata.json").read_text())
    owners = []
    for shard in manifest["shards"]:
        group = shard["group_id"]
        envelope = file_sha256(
            repository / shard["snapshot_path"] / "primary-lsm" / "directory.key"
        )
        candidates = []
        for node in source[group]:
            root = cluster.root / f"data-{node}-replicas"
            (primary, owner), _ = _table_directory_stores(
                root, group, (root / "root_identity.checkpoint").read_bytes()
            )
            if file_sha256(primary / "directory.key") == envelope:
                candidates.append(owner)
        (owner,) = candidates
        owners.append({"group_id": group, "owner": owner})
    assert {item["group_id"] for item in owners} == source.keys()

    transport = tmp_path / "transport.json"
    transport.touch(mode=0o600)
    transport.write_text(
        json.dumps(
            {
                "active": "multi-export",
                "keys": [{"id": "multi-export", "key": secrets.token_hex(32)}],
            }
        )
    )
    exported = tmp_path / "multi.afe"
    subprocess.run(
        [
            binary,
            "backup",
            "--export-existing",
            "--backup-id",
            backup_id,
            "--location",
            _file_location(repository),
            "--out",
            exported,
            "--keyring",
            transport,
            "--cipher",
            "aes256-gcm",
        ],
        check=True,
        timeout=30,
        capture_output=True,
    )
    archived = {
        "ref": "multi-native",
        "format": "native_primary_afe",
        "path": str(exported),
        "sha256": file_sha256(exported).hex(),
        "native_primary_owners": owners,
    }
    return archived, transport


def _check_archive_only_retirement(tmp_path, retiring, probe, issued):
    scripts = REPO_ROOT.parent / "scripts"
    inventory = tmp_path / "inventory.json"
    audit = tmp_path / "audit.json"
    report = json.loads(audit.read_bytes())
    (archived,) = json.loads(inventory.read_bytes())["copies"]
    (receipt,) = issued["copies"]
    identity = issued["recovery_identity"]
    receipts = tmp_path / "receipts.json"
    receipts.write_text(json.dumps(issued))
    plan = {
        "version": 3,
        "not_before": report["started_at"],
        "valid_until": (datetime.now(UTC) + timedelta(minutes=5)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "fleet_retiring_keys": [retiring],
        "scopes": [
            {
                "id": "archives",
                "key_dependency_version": 1,
                "audit": "retained-backup-keys",
                "scope": {"repository_roots": [], "directory_envelope_roots": []},
                "inventory": inventory.name,
                "inventory_sha256": file_sha256(inventory).hex(),
                "report": "audit.json",
                "report_sha256": file_sha256(audit).hex(),
                "retiring_keys": [retiring],
                "retiring_archive_ciphers": [],
            }
        ],
        "backup_recovery": {
            "path": receipts.name,
            "sha256": file_sha256(receipts).hex(),
            "recovery_identity": identity,
            "report_version": 2,
            "native_primary_probes": {"archives": {archived["ref"]: probe}},
        },
    }
    path = tmp_path / "plan.json"

    def verify(exit_code):
        path.write_text(json.dumps(plan))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                scripts / "verify_key_retirement_evidence.py",
                "--dependency-manifest",
                path,
            ],
            capture_output=True,
            timeout=30,
        )
        assert result.returncode == exit_code, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    # Pin a structurally valid receipt that reuses one audited source
    # envelope. Even a matching row digest and roster cannot prove rekeying.
    reused = json.loads(receipts.read_bytes())
    destination = reused["copies"][0]["native_primary_restore"]["destination_groups"]
    voter = destination[-1]["voters"][0]
    voter["envelope_sha256"] = report["copies"][0]["native_primaries"][0][
        "envelope_sha256"
    ]
    voter["reopened_envelope_sha256"] = voter["envelope_sha256"]
    voter["successor_envelope_sha256"] = voter["envelope_sha256"]
    receipts.write_text(json.dumps(reused))
    plan["backup_recovery"]["sha256"] = file_sha256(receipts).hex()
    rejected = verify(2)
    assert "dependency_manifest" not in rejected
    assert rejected["fleet"]["backup_recovery"]["status"] == "unverified"
    receipts.write_text(json.dumps(issued))
    plan["backup_recovery"]["sha256"] = file_sha256(receipts).hex()

    # Keep the same union of voter IDs while assigning voters to the wrong
    # ranges. A fleet-wide headcount cannot detect this mismatch.
    rosters = probe["voter_rosters"]
    probe["voter_rosters"] = rosters[1:] + rosters[:1]
    rejected = verify(2)
    assert "dependency_manifest" not in rejected
    assert rejected["fleet"]["backup_recovery"]["status"] == "unverified"
    probe["voter_rosters"] = rosters
    output = verify(1)
    assert output["fleet"]["backup_recovery"]["status"] == "verified"
    (decision,) = output["fleet"]["keys"]
    assert decision["status"] == "retirement_dependency"
    (resource,) = output["dependency_manifest"]["scopes"][0]["resources"]
    evidence = resource["backup_recovery"]["native_primary_restore"]
    assert evidence["verified_voter_count"] == 6
    assert evidence["verified_write_count"] == 3
    assert evidence["row_count"] == probe["row_count"]
    assert evidence["destination_groups"] == [
        group["group_id"]
        for group in receipt["native_primary_restore"]["destination_groups"]
    ]


def _check_restored_data_inventory(target, rosters, markers):
    """Match every stopped store against the placement-specific fleet inventory."""
    receipts = []
    _assert_quepaxa_table_protection(
        target, rosters, markers, inventory=receipts, rosters=rosters
    )
    command = [
        sys.executable,
        "-B",
        REPO_ROOT.parent / "scripts/collect_quepaxa_data_inventory.py",
        "--incarnation",
        target.catalog_incarnation,
        "--members",
        *map(str, target.data_node_ids),
    ]
    for node in target.data_node_ids:
        root = target.data_volumes[node - 4] / f"data-{node}-replicas"
        identity = (root / "root_identity.checkpoint").read_bytes()
        command.extend(
            [
                "--voter",
                str(node),
                root,
                identity[12:28].hex(),
                "WAL",
                "DATA",
                "PRIMARY",
            ]
        )
        for group, voters in rosters.items():
            if node in voters:
                cursor = (
                    root / f"group-{group}/node-{node}/quepaxa-applied.v1"
                ).read_bytes()
                app, _ = applied_checkpoint(cursor, group)
                command.extend(["--disk-shard", root, str(group), str(app), "1"])
    candidate = json.loads(subprocess.check_output(command, timeout=30))
    expected = {
        path / "directory.key": (owner, ring, receipt)
        for path, owner, ring, receipt in receipts
    }
    _assert_independent_journals(candidate["copies"])
    _assert_replica_wal_controls(candidate["copies"])
    envelopes = [row for row in candidate["copies"] if row["format"] == "directory_key"]
    assert (
        len(envelopes)
        == len(expected)
        == 2 * len(target.data_node_ids) + 4 * sum(map(len, rosters.values()))
    )
    for row in envelopes:
        owner, ring, receipt = expected.pop(Path(row["path"]))
        assert row["sha256"] == receipt["sha256"]
        assert row["owner"] == owner == receipt["key_dependency"]["member"]
        assert ring == Path(
            target.process_env[f"ANTFLY_QUEPAXA_{row['recovery_profile']}_KEYRING"]
        )


def _recover_retained_native(
    binary,
    monkeypatch,
    work,
    transport,
    historical,
    table,
    documents,
    expected_ranges,
    archived,
    *,
    inserts,
    relational=False,
    data_voters=3,
    pin_rosters=None,
    verify_recovery=None,
):
    """Restore the audited AFE into a fresh cluster, then remove the source keys."""
    from test_encrypted_volume_recovery import recovery_cli
    from recovery.native_primary import rows_digest

    setting = "ANTFLY_QUEPAXA_PRIMARY_KEYRING"
    ring = work / "drill-primary.json"
    active = {"id": "quepaxa-drill", "key": secrets.token_hex(32)}
    ring.touch(mode=0o600)
    ring.write_text(
        json.dumps(
            {
                "active": active["id"],
                "keys": [active, *json.loads(historical.read_text())["keys"]],
            }
        )
    )
    with monkeypatch.context() as env:
        # The isolated target must never retain the source cluster's other keyrings.
        for role in ("WAL", "METADATA", "DATA", "DATA_SNAPSHOT"):
            env.delenv(f"ANTFLY_QUEPAXA_{role}_KEYRING", raising=False)
        env.setenv("TMPDIR", str(work))
        env.setenv(setting, str(ring))
        env.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", secrets.token_hex(16))
        target = ThreeByThreeBackupCluster(
            binary,
            backend="quepaxa",
            root_parent=work,
            data_voters=data_voters,
            protect_quepaxa_replica=True,
        )
    try:
        archive = target.root / "drill.afe"
        shutil.copyfile(archived["path"], archive)
        with archive.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        assert digest == archived["sha256"]
        repository = target.root / "drill-repository"
        repository.mkdir()

        # Assignment can precede the worker's ready generation. Probe the
        # read-only route before submitting the restore exactly once.
        def ready_owner():
            index = target.quepaxa_metadata_work_owner_once()
            if index is None:
                return None
            try:
                response = requests.get(
                    f"{target.metadata_admin_urls[index]}/db/v1/restore/jobs",
                    auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                    timeout=2,
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if response.status_code == 503:
                return None
            assert response.status_code == 200, response.text
            return index

        owner = wait_until(
            ready_owner,
            ready_when=lambda i: i is not None,
            timeout_s=45,
        )
        assert owner is not None, target.debug_logs()
        restored = recovery_cli(binary)(
            target.root,
            "--output",
            "json",
            "restore",
            "--input",
            archive,
            "--keyring",
            transport,
            "--table",
            table,
            "--connection",
            BACKUP_CONNECTION,
            "--location",
            _file_location(repository),
            "--url",
            target.metadata_admin_urls[owner],
            "--wait",
            "--wait-timeout",
            "120",
            timeout=150,
        )
        job = json.loads(restored.stdout)
        assert job["phase"] == "succeeded", restored.stdout
        assert wait_until(lambda: target.refresh_table_identity(table), timeout_s=30)

        def placements():
            return target.fully_replicated_topology(
                table, shard_count=len(expected_ranges), replica_count=3
            )

        topology = wait_until(placements, timeout_s=90)
        assert topology is not None, target.debug_logs()
        rosters = _restore_rosters(target, topology[1], 3)
        ranges = _range_inventories(target, topology, documents)
        assert [item for _, item in ranges] == expected_ranges
        if pin_rosters is not None:
            pin_rosters(
                [[str(node) for node in sorted(rosters[group])] for group, _ in ranges]
            )

        def scan(documents, ranges):
            populated = {group for group, item in ranges if item["row_count"]}
            _assert_group_local_rows(
                target, (topology[0], populated), documents, rosters=rosters
            )
            # Point reads cannot cover empty shards. Stream every range too.
            return {
                group: _scan_restored_rows(
                    target,
                    topology,
                    documents,
                    expected,
                    group=group,
                    voters=rosters[group],
                )
                for group, expected in ranges
            }

        original = scan(documents, ranges)
        before = [str(process.pid) for process in target.data_procs]
        opened = {}
        primary_paths = {}

        def remove_sources():
            archive.unlink()
            shutil.rmtree(repository)
            ring.write_text(json.dumps({"active": active["id"], "keys": [active]}))
            markers = [
                marker
                for row in documents.values()
                for marker in _retained_row_markers(row)
            ]
            if pin_rosters is not None:
                _check_restored_data_inventory(target, rosters, markers)
            for node in target.data_node_ids:
                root = target.root / f"data-{node}-replicas"
                identity = (root / "root_identity.checkpoint").read_bytes()
                for group, voters in rosters.items():
                    if node not in voters:
                        continue
                    (primary, owner), _ = _table_directory_stores(root, group, identity)
                    primary_paths[group, node] = primary, owner
                    opened[group, node] = _verify_directory_key(
                        binary, primary, owner, ring, active["id"]
                    )
                    assert (
                        opened[group, node]["sha256"]
                        == file_sha256(primary / "directory.key").hex()
                    )
                _assert_markers_absent(root, markers)
            if verify_recovery:
                replacement_digest = file_sha256(ring)
                verify_recovery(target, historical, transport, archived["path"])
                assert not archive.exists() and not repository.exists()
                assert file_sha256(ring) == replacement_digest
                for pair, (path, owner) in primary_paths.items():
                    assert (
                        _verify_directory_key(binary, path, owner, ring, active["id"])
                        == opened[pair]
                    )

        target.restart_cold_majority(
            metadata=False, voters=range(data_voters), inspect_stopped=remove_sources
        )
        assert wait_until(lambda: placements() == topology, timeout_s=90), (
            target.debug_logs()
        )
        assert _restore_rosters(target, topology[1], 3) == rosters
        reopened = scan(documents, ranges)
        # Confirm the same enrolled envelope still protects each serving
        # primary after replay, including ranges with no rows to hydrate.
        serving = {}
        for pair, (path, owner) in primary_paths.items():
            serving[pair] = _verify_directory_key(
                binary, path, owner, ring, active["id"]
            )
            assert serving[pair] == opened[pair], pair
        # Exercise a write on every restored range with only the new key.
        assert not inserts.keys() & documents.keys()
        updated = documents | inserts
        successors = _range_inventories(target, topology, updated)
        for (group, old), (next_group, new) in zip(ranges, successors, strict=True):
            assert group == next_group and new["row_count"] == old["row_count"] + 1
        detached = [str(process.pid) for process in target.data_procs]
        with requests.Session() as session:
            session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            if relational:
                url = f"{target.data_api_urls[0]}/tables/{table}"
                schema = _check_response(session.get(url, timeout=10))["schema"]
                response = session.post(
                    url + "/rows/mutate",
                    json={
                        "schema_version": schema["version"],
                        "mutations": [
                            {"key": key, "expected_version": "0", "row": fields}
                            for key, fields in inserts.items()
                        ],
                        "sync_level": "write",
                    },
                    timeout=30,
                )
                assert response.status_code == 201, response.text
            else:
                _batch_cluster_docs_when_writable(
                    target, session, table, inserts=inserts, observation_timeout_s=90
                )
        written = scan(updated, successors)
        assert detached == [str(process.pid) for process in target.data_procs]
        target.restart_cold_majority(metadata=False, voters=range(data_voters))
        assert wait_until(lambda: placements() == topology, timeout_s=90), (
            target.debug_logs()
        )
        assert _restore_rosters(target, topology[1], 3) == rosters
        final = scan(updated, successors)
        envelopes = {}
        for pair, (path, owner) in primary_paths.items():
            envelope = _verify_directory_key(binary, path, owner, ring, active["id"])
            assert envelope == opened[pair], pair
            envelopes[pair] = envelope["sha256"]
        destination_groups = [
            {
                "group_id": group,
                **expected,
                "successor_sha256": successor["rows_sha256"],
                "voters": [
                    {
                        "voter": str(node),
                        "before_process": prior,
                        "after_process": cold,
                        "successor_process": str(process.pid),
                        "successor_envelope_sha256": envelopes[group, node],
                        "written_count": written[group][node]["row_count"],
                        "written_sha256": written[group][node]["rows_sha256"],
                        "successor_count": final[group][node]["row_count"],
                        "successor_sha256": final[group][node]["rows_sha256"],
                        "envelope_sha256": opened[group, node]["sha256"],
                        "reopened_envelope_sha256": serving[group, node]["sha256"],
                        "wrapping_key_id": opened[group, node]["wrapping_key_id"],
                        "before_count": original[group][node]["row_count"],
                        "before_sha256": original[group][node]["rows_sha256"],
                        "after_count": reopened[group][node]["row_count"],
                        "after_sha256": reopened[group][node]["rows_sha256"],
                    }
                    for node, prior, cold, process in zip(
                        target.data_node_ids,
                        before,
                        detached,
                        target.data_procs,
                        strict=True,
                    )
                    if node in rosters[group]
                ],
            }
            for (group, expected), (_, successor) in zip(
                ranges, successors, strict=True
            )
        ]
        return {
            "native_primary_restore": {
                "job_id": job["job_id"],
                "source_groups": sorted(
                    item["group_id"] for item in archived["native_primary_owners"]
                ),
                "destination_groups": destination_groups,
                "destination_key": active["id"],
                "row_count": len(documents),
                "rows_sha256": rows_digest(destination_groups),
            },
            "source": {"ref": archived["ref"]},
            "sha256": digest,
            "restored": True,
            "cold_reopen": True,
            "data_verified": True,
            "recovered_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
    finally:
        target.stop()


def _restored_consensus_inventory(cluster, root, group, node):
    """Include the restored WAL and both projections in the cold audit."""
    identity = data_root_id((root / "root_identity.checkpoint").read_bytes()).hex()
    wal = root / QuePaxaShard.wal_path(group, node, 1)
    shard = QuePaxaShard(group, _quepaxa_application(wal, group), 1)
    targets = [
        (target.path, target, target.role)
        for target in quepaxa_data_directories(
            node, cluster.catalog_incarnation.encode().hex(), identity, [shard]
        )
        if target.role in ("wal", "data")
    ]
    assert len(targets) == 3
    scope = cluster.process_env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"]
    cut = directory_envelope_members(root, track_payloads=True)
    selected = select_data_wals(root, targets, cut[2], scope)
    for label, target, profile in targets:
        key = root / target.path / "directory.key"
        item = dict(
            ref=f"voter-{node}-{label}",
            format="directory_key",
            path=str(key),
            owner=target.owner,
            recovery_profile=profile,
            sha256=file_sha256(key).hex(),
        )
        if target.path in selected:
            item.update(
                generation_fields(target, selected[target.path], scope, cut[2], {})
            )
        yield item, wal.parent if profile == "wal" else key.parent
    assert directory_envelope_members(root, track_payloads=True) == cut


def _check_voter_retirement(
    cluster,
    inventory,
    copies,
    report,
    roots,
    stores,
    profiles,
    group,
    *,
    table,
    topology,
    documents,
    expected,
    recover_archive,
    rows_sha256,
    successor_rows_sha256,
    row_count,
):
    # Act as the operator after verifying a cold quorum and direct local reads.
    # Independently re-open each live envelope with only the replacement key.
    inventory.write_text(json.dumps({"version": 1, "copies": copies}))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    roles = json.loads(profiles.read_bytes())
    keyrings = {
        row["ref"]: Path(roles[row["recovery_profile"]]["keyring"])
        for row in copies
        if row["format"] == "directory_key"
    }
    roster, recovered = [], []
    utc = "%Y-%m-%dT%H:%M:%SZ"
    for voter in cluster.data_node_ids:
        member = {
            "cluster": cluster.catalog_incarnation,
            "voter": str(voter),
            "rollout": str(group),
            "scope_id": "tables",
        }
        root = cluster.root / f"data-{voter}-replicas"
        opened = {}
        for ref, (path, owner, keyring) in stores[voter].items():
            assert keyring == keyrings[ref]
            receipt = _verify_directory_key(
                cluster.cli_binary,
                path,
                owner,
                keyring,
                json.loads(keyring.read_bytes())["active"],
            )
            opened[ref] = {
                "store_id": receipt["store_id"],
                "envelope_sha256": receipt["sha256"],
                "wrapping_key_id": receipt["wrapping_key_id"],
            }
        assert len(opened) == 6
        roster.append(
            dict(
                **member,
                data_root_id=data_root_id(
                    (root / "root_identity.checkpoint").read_bytes()
                ).hex(),
                stores={ref: row["wrapping_key_id"] for ref, row in opened.items()},
            )
        )
        recovered.append(
            dict(
                **member,
                inventory_sha256=digest,
                stores=opened,
                cold_reopen=True,
                local_read=True,
                quorum_healthy=True,
                recovered_at=datetime.now(UTC).strftime(utc),
            )
        )
    directory = inventory.parent
    audit = directory / "local-report.json"
    audit.write_text(json.dumps(report))
    recovery = directory / "cold-recovery.json"
    recovery.write_text(json.dumps({"version": 1, "voters": recovered}))
    scope = {
        "id": "tables",
        "key_dependency_version": 1,
        "audit": "retained-backup-keys",
        "scope": {
            "repository_roots": [],
            "directory_envelope_roots": [str(root) for root in roots],
        },
        "inventory": inventory.name,
        "inventory_sha256": digest,
        "report_sha256": file_sha256(audit).hex(),
        "report": audit.name,
        "retiring_keys": ["table-original", "inspection"],
        "retiring_archive_ciphers": [],
    }
    plan = directory / "retirement-plan.json"
    settings = {
        "require_audit_pins": True,
        "version": 4,
        "not_before": report["started_at"],
        "valid_until": (datetime.now(UTC) + timedelta(minutes=5)).strftime(utc),
        "scopes": [scope],
        "fleet_retiring_keys": ["table-original", "inspection"],
        "voter_recovery": {
            "roster": roster,
            "retained_directories": {
                "tables": [
                    row["ref"]
                    for row in copies
                    if row["format"] == "directory_key"
                    and row["ref"].startswith("retained-")
                ]
            },
            "path": recovery.name,
            "sha256": hashlib.sha256(recovery.read_bytes()).hexdigest(),
        },
    }

    def check(expected_exit, *extra):
        plan.write_text(json.dumps(settings))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts" / "verify_key_retirement_evidence.py",
                "--dependency-manifest",
                *extra,
                plan,
            ],
            check=False,
            capture_output=True,
            timeout=30,
        )
        assert result.returncode == expected_exit, (result.stdout, result.stderr)
        output = json.loads(result.stdout)
        fleet = output["fleet"]
        if expected_exit == 2:
            assert "dependency_manifest" not in output
        elif settings["version"] == 5:
            (scope_manifest,) = output["dependency_manifest"]["scopes"]
            expected_spools = {
                (row["ref"], digest): spool["key_dependency"]
                for row in report["copies"]
                for digest, spool in row.get("restore_spools", {}).items()
            }
            assert {
                (resource["resource"]["ref"], component["member"]): component[
                    "envelope"
                ]
                for resource in scope_manifest["resources"]
                for component in resource["components"]
                if component["role"] == "restore_spool"
            } == expected_spools
            (archive_resource,) = [
                entry
                for entry in scope_manifest["resources"]
                if entry["resource"]["ref"] == archived["ref"]
            ]
            assert archive_resource["backup_recovery"]["native_primary_restore"] == {
                "job_id": proof["job_id"],
                "source_groups": proof["source_groups"],
                "destination_groups": [
                    item["group_id"] for item in proof["destination_groups"]
                ],
                "row_count": row_count,
                "verified_voter_count": len(cluster.data_node_ids),
                "verified_write_count": 1,
            }
        assert fleet["voter_recovery"]["status"] == "verified", fleet
        assert fleet["voter_recovery"]["store_count"] == 18
        assert fleet["voter_recovery"]["retained_directory_count"] == len(
            settings["voter_recovery"]["retained_directories"]["tables"]
        )
        decisions = {item["key"]: item for item in fleet["keys"]}
        assert decisions["inspection"]["dependencies"] == []
        assert [
            item["ref"] for item in decisions["table-original"]["dependencies"]
        ] == [row["ref"] for row in copies if row["ref"].startswith("retained-")]
        if expected_exit == 1:
            assert decisions["inspection"]["status"] == "verified_clear", fleet
            assert decisions["table-original"]["status"] == "retirement_dependency", (
                fleet
            )
        else:
            assert all(item["status"] == "unverified" for item in fleet["keys"]), fleet
        return fleet

    check(1)
    settings["version"] = 5
    receipt_path = directory / "backup-recovery.json"
    identity = "quepaxa-drill"
    (archived,) = [entry for entry in copies if entry["format"] == "native_primary_afe"]
    probe = {
        "destination_key": "quepaxa-drill",
        "rows_sha256": rows_sha256,
        "successor_rows_sha256": successor_rows_sha256,
        "row_count": row_count,
        "voter_rosters": [[str(node) for node in cluster.data_node_ids]],
    }

    def publish(receipts):
        receipt_path.write_text(
            json.dumps(
                {"version": 2, "recovery_identity": identity, "copies": receipts}
            )
        )
        settings["backup_recovery"] = {
            "path": receipt_path.name,
            "recovery_identity": identity,
            "report_version": 2,
            "native_primary_probes": {scope["id"]: {archived["ref"]: probe}},
            "sha256": hashlib.sha256(receipt_path.read_bytes()).hexdigest(),
        }

    publish([])
    assert check(2)["backup_recovery"]["status"] == "unverified"
    receipt = dict(
        scope_id=scope["id"], inventory_sha256=digest, **recover_archive(archived)
    )
    publish([{k: v for k, v in receipt.items() if k != "native_primary_restore"}])
    assert check(2)["backup_recovery"]["status"] == "unverified"
    # Replay the isolated controller's observations through the local
    # receipt issuer before reconciling against the original fleet audit.
    proof = receipt["native_primary_restore"]
    summary = _issue_native_receipt(
        cluster.cli_binary, inventory, scope["id"], identity, archived, probe, receipt
    )
    publish(summary["copies"])
    verified = check(1)["backup_recovery"]
    assert verified["status"] == "verified" and verified["copy_count"] == 1

    checkpoint = _roll_recovered_voters(
        cluster,
        table,
        topology,
        documents,
        expected,
        settings,
        recovered,
        recovery,
        plan,
        stores,
        approved_keys=[
            "journal",
            "metadata-next",
            "projection",
            "table-next",
            "transfer",
        ],
        retained_dependency=True,
    )
    final = check(1, "--resume-from", checkpoint)
    assert final["voter_recovery"]["rolling"]["group_count"] == 1


def _install_quepaxa_rotation_snapshot(
    cluster, monkeypatch, table, topology, documents
):
    """Recover a stopped disk image from before both donors compacted."""
    (group,) = topology[1]
    _assert_group_local_rows(cluster, topology, documents)
    roots = [
        cluster._data_volume(node)
        / f"data-{node}-replicas"
        / f"group-{group}/node-{node}"
        for node in cluster.data_node_ids
    ]

    def stop(index):
        proc = cluster.data_procs[index]
        proc.kill()
        proc.wait(timeout=10)

    def write(key):
        update = {key: {"body": secrets.token_hex(32)}}
        with requests.Session() as session:
            _batch_cluster_docs_when_writable(cluster, session, table, inserts=update)
        documents.update(update)

    stop(2)
    application, old_index = applied_checkpoint(
        (roots[2] / "quepaxa-applied.v1").read_bytes(), group
    )
    # Each donor must see both peers to drain safely. Take a cold image
    # on the encrypted fixture volume, then let all three voters advance.
    replica = roots[2].parents[1]
    saved = cluster.root / "stopped-receiver"
    shutil.copytree(replica, saved, symlinks=True)
    cluster.restart_crashed_node(metadata=False, index=2)
    _assert_group_local_rows(cluster, topology, documents)
    for i in range(2):
        write(f"donor-{i}")
    _assert_group_local_rows(cluster, topology, documents)
    command = cluster._data_command
    for i in (0, 1):
        stop(i)
        with monkeypatch.context() as patch:
            patch.setattr(
                cluster,
                "_data_command",
                lambda index: [*command(index), "--quepaxa-compact-group", str(group)],
            )
            cluster.restart_crashed_node(metadata=False, index=i)
        selector = roots[i] / "quepaxa-voter-wal.v1"
        assert wait_until(selector.is_file, timeout_s=30), cluster.debug_logs()
        assert int.from_bytes(selector.read_bytes()[60:68], "little") > old_index + 1
        _assert_group_local_rows(cluster, topology, documents, voters={i})

    # Restore only the isolated receiver. Keep both donors and their
    # committed history online throughout recovery.
    stop(2)
    displaced = cluster.root / "displaced-receiver"
    replica.rename(displaced)
    saved.rename(replica)
    cluster.restart_crashed_node(metadata=False, index=2)
    selector = roots[2] / "quepaxa-voter-wal.v1"
    assert wait_until(selector.is_file, timeout_s=60), cluster.debug_logs()
    selected = selector.read_bytes()
    assert selected[:4] == b"QWG2"
    _assert_group_local_rows(cluster, topology, documents)
    write("after-install")
    _assert_group_local_rows(cluster, topology, documents)
    generation = roots[2] / ("quepaxa-wal-" + selected[4:20].hex())
    cursor = (generation / "quepaxa-applied.v1").read_bytes()
    app, index = applied_checkpoint(cursor, group)
    assert app == application and index > int.from_bytes(selected[60:68], "little")
    with (generation / "quepaxa-compaction-snapshot.v1").open("rb") as package:
        package.seek(-32, os.SEEK_END)
        assert cursor[68:100] == package.read(32)
    # Drop the fixture-only copy before starting the retirement audit.
    shutil.rmtree(displaced)


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize("installed", [False, True], ids=["local", "installed"])
def test_quepaxa_compacted_consensus_key_retirement(monkeypatch, request, installed):
    """Recover each selected WAL on successor-only keys before granting local clearance."""
    from encrypted_volumes import encrypted_image
    from test_encrypted_volume_recovery import keyring

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_image("quepaxa-rotation") as work:
        rings = _quepaxa_session_keys(monkeypatch, work)
        # The metadata journal remains live on WAL throughout this drill.
        old_wal = keyring(work / "data-wal.json", "data-wal")
        replacement = {
            role: keyring(work / f"next-{role}.json", f"next-{role}")
            for role in ("WAL", "DATA")
        }
        cluster = ThreeByThreeBackupCluster(
            binary, backend="quepaxa", root_parent=work, data_wal_keyring=old_wal
        )
        try:
            table = "rotation_probe"
            documents = {"retained": {"body": secrets.token_hex(32)}}
            with requests.Session() as session:
                _create_cluster_table_when_admitted(
                    cluster, session, table, {"num_shards": 1}
                )
                topology = wait_until(
                    lambda: cluster.fully_replicated_topology(table, shard_count=1),
                    timeout_s=60,
                )
                assert topology
                (group,) = topology[1]
                _batch_cluster_docs_when_writable(
                    cluster, session, table, inserts=documents
                )
            roots, voters, pins = [], [], []
            if installed:
                _install_quepaxa_rotation_snapshot(
                    cluster, monkeypatch, table, topology, documents
                )
            placement = None
            command = cluster._data_command
            for index, node in enumerate(cluster.data_node_ids):
                disk = cluster._data_volume(node) / f"data-{node}-replicas"
                root_id = (disk / "root_identity.checkpoint").read_bytes()[12:28].hex()
                wal = disk / QuePaxaShard.wal_path(group, node, 1)
                selector = wal.parent / "quepaxa-voter-wal.v1"
                if installed:
                    selection = selector.read_bytes()
                    if selection[:4] != b"QWG1":
                        wal = (
                            wal.parent
                            / ("quepaxa-wal-" + selection[4:20].hex())
                            / "wal"
                        )
                shard = QuePaxaShard(group, _quepaxa_application(wal, group))
                if placement is not None:
                    assert shard == placement
                placement = shard
                roots.append(disk)
                voters.append((str(node), disk, root_id, "WAL", "DATA", "PRIMARY"))
                for compact in (False,) if installed else (True, False):
                    _assert_group_local_rows(cluster, topology, documents)
                    _rewrap_consensus_disk(
                        cluster,
                        disk,
                        node,
                        root_id,
                        [shard],
                        {},
                        replacement,
                        expect_open=True,
                    )
                    proc = cluster.data_procs[index]
                    proc.kill()
                    proc.wait(timeout=10)
                    if index == 0 and (compact or installed):
                        # A supervisor must not reopen this disk between
                        # preflight and publication of a replacement envelope.
                        import fcntl

                        guard = os.open(disk, os.O_RDONLY | os.O_DIRECTORY)
                        try:
                            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            denied = subprocess.run(
                                command(index),
                                env=cluster.process_env,
                                cwd=REPO_ROOT,
                                capture_output=True,
                                timeout=15,
                            )
                            assert (
                                denied.returncode != 0
                                and b"DataRootAlreadyOpen" in denied.stderr
                            ), denied.stderr[-256:]
                        finally:
                            os.close(guard)
                    peers = set(range(3)) - {index}
                    _assert_group_local_rows(
                        cluster,
                        topology,
                        documents,
                        voters=peers,
                        consistency="read_index",
                    )
                    if not compact:
                        pin, _ = _rewrap_consensus_disk(
                            cluster, disk, node, root_id, [shard], {}, replacement
                        )
                        pins.append(pin)
                    with monkeypatch.context() as patch:
                        if compact:
                            patch.setattr(
                                cluster,
                                "_data_command",
                                lambda i: [
                                    *command(i),
                                    "--quepaxa-compact-group",
                                    str(group),
                                ],
                            )
                        cluster.restart_crashed_node(metadata=False, index=index)
                    assert wait_until(selector.is_file, timeout_s=30)
                    if installed:
                        assert selector.read_bytes() == selection
                    assert wait_until(
                        lambda: (
                            cluster.fully_replicated_topology(table, shard_count=1)
                            == topology
                        ),
                        timeout_s=60,
                    )
                    _assert_group_local_rows(cluster, topology, documents)

            # Capture a consistent offline audit. Reopen all voters, then
            # qualify each restart from a separately verified progress cut.
            root = cluster.root
            profiles = root / "consensus-profiles.json"
            profiles.write_text(
                json.dumps(
                    {
                        role: {"keyring": str(path)}
                        for role, path in (rings | replacement).items()
                        if role != "METADATA"
                    }
                )
            )
            base = root / "consensus-inventory.json"
            retiring = ["DATA", "data-wal"]

            def inspect():
                inventory = quepaxa_inventory.collect(
                    cluster.catalog_incarnation,
                    cluster.data_node_ids,
                    [placement],
                    voters,
                )
                assert (
                    sum("quepaxa_generation" in row for row in inventory["copies"]) == 3
                )
                assert sum(
                    "install_tag" in row.get("quepaxa_generation", {})
                    for row in inventory["copies"]
                ) == int(installed)
                base.write_text(json.dumps(inventory))
                result = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
                        base,
                        "--antfly",
                        cluster.cli_binary,
                        "--keyring-profiles",
                        profiles,
                        "--require-key-descriptors",
                        *(arg for key in retiring for arg in ("--retiring-key", key)),
                        *(
                            arg
                            for disk in roots
                            for arg in ("--directory-envelope-root", disk)
                        ),
                    ],
                    env=cluster.process_env,
                    capture_output=True,
                    timeout=120,
                )
                assert result.returncode == 0, result.stderr[:256]
                report = json.loads(result.stdout)
                _check_voter_fleet(base, roots, report, retiring, 2, rotation_pins=pins)

            cluster.restart_cold_majority(
                metadata=False, voters=(0, 1, 2), inspect_stopped=inspect
            )
            settings = json.loads((root / "consensus-inventory-plan.json").read_bytes())
            report = json.loads((root / "consensus-inventory-audit.json").read_bytes())
            _roll_audited_voters(
                cluster,
                table,
                topology,
                documents,
                settings,
                {row["ref"]: row for row in report["copies"]},
                profiles,
                ["METADATA", "PRIMARY", "DATA_SNAPSHOT", "next-WAL", "next-DATA"],
                expected_snapshot_key="DATA_SNAPSHOT",
            )
            if installed:
                _reject_wrong_installation_receipt(cluster, group)

        finally:
            cluster.stop()
    record_volume_evidence(request)


def _reject_wrong_installation_receipt(cluster, group):
    """A valid cursor checksum cannot substitute for the installed snapshot tag."""
    from blake3 import blake3

    root = cluster.root
    plan = json.loads((root / "index-rolling-plan.json").read_bytes())
    recovery = plan["voter_recovery"]
    receipt = json.loads((root / recovery["path"]).read_bytes())
    final = receipt["final"][cluster.catalog_incarnation]
    voter = str(cluster.data_node_ids[2])
    reports = final["data_checkpoints"][voter]
    cursor = bytearray.fromhex(reports[str(group)])
    assert len(cursor) == 132
    cursor[68] ^= 1
    cursor[-32:] = blake3(cursor[:-32]).digest()
    reports[str(group)] = cursor.hex()
    changed = root / "changed-installation.json"
    changed.write_text(json.dumps(receipt))
    recovery.update(path=changed.name, sha256=file_sha256(changed).hex())
    replay = root / "changed-installation-plan.json"
    replay.write_text(json.dumps(plan))
    rejected = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
            "--dependency-manifest",
            replay,
        ],
        capture_output=True,
        timeout=30,
    )
    assert rejected.returncode == 2, rejected.stderr
    blocked = json.loads(rejected.stdout)
    assert "dependency_manifest" not in blocked
    assert "installed snapshot claim" in blocked["fleet"]["voter_recovery"]["reason"]


def _roll_index_voters(
    cluster, table, topology, documents, check_index, *, expect_snapshots
):
    """Reconcile the stopped audit with the live graph cohort at every restart."""
    root = cluster.root
    settings = json.loads((root / "vector-inventory-plan.json").read_bytes())
    audit = root / "index-predecessor-audit.json"
    receipts = {r["ref"]: r for r in json.loads(audit.read_bytes())["copies"]}
    (scope,) = settings["scopes"]
    scope.update(
        report=audit.name,
        report_sha256=file_sha256(audit).hex(),
        retiring_keys=["test"],
    )
    approved = [
        "index-successor-data",
        "index-successor-primary",
        "index-successor-wal",
        "transfer",
    ]
    if cluster.backend == "quepaxa":
        approved.append("index-successor-metadata")
    _roll_audited_voters(
        cluster,
        table,
        topology,
        documents,
        settings,
        receipts,
        root / "vector-profiles.json",
        approved,
        check_index,
        expected_snapshot_key="transfer" if expect_snapshots else None,
    )


def _roll_audited_voters(
    cluster,
    table,
    topology,
    documents,
    settings,
    receipts,
    profiles,
    approved,
    check_index=None,
    *,
    voters=None,
    admitted=None,
    expected_snapshot_key=None,
):
    root = cluster.root
    (scope,) = settings["scopes"]
    copies = json.loads((root / scope["inventory"]).read_bytes())["copies"]
    snapshot_voters = set()
    if expected_snapshot_key:
        for row in copies:
            if row["format"] == "raft_snapshot" or "quepaxa_generation" in row:
                snapshot_voters.add(row["owner"].rsplit("/", 1)[-1])
        assert snapshot_voters
    roles = json.loads(profiles.read_bytes())
    roster, recovered, stores = [], [], {}
    for node in cluster.data_node_ids if voters is None else sorted(voters):
        disk = (
            cluster.data_volumes[cluster.data_node_ids.index(node)]
            / f"data-{node}-replicas"
        )
        member = dict(
            cluster=cluster.catalog_incarnation,
            voter=str(node),
            rollout=str(next(iter(topology[1]))),
            scope_id=scope["id"],
        )
        stores[node] = {}
        opened = {}
        for item in copies:
            path = Path(item["path"])
            if item["format"] != "directory_key" or not path.is_relative_to(disk):
                continue
            if "quepaxa_history" in item:
                continue
            ref = item["ref"]
            receipt = receipts[ref]
            stores[node][ref] = (
                path.parent,
                item["owner"],
                Path(roles[item["recovery_profile"]]["keyring"]),
            )
            opened[ref] = dict(
                store_id=receipt["object_id"],
                envelope_sha256=receipt["expected_sha256"],
                wrapping_key_id=receipt["wrapping_key_id"],
            )
        assert len(opened) == 6
        roster.append(
            dict(
                **member,
                data_root_id=(disk / "root_identity.checkpoint")
                .read_bytes()[12:28]
                .hex(),
                stores={ref: store["wrapping_key_id"] for ref, store in opened.items()},
            )
        )
        recovered.append(
            dict(
                **member,
                stores=opened,
                inventory_sha256=scope["inventory_sha256"],
            )
        )
    recovery = root / "index-restarts.json"
    plan = root / "index-rolling-plan.json"
    settings.update(
        version=4,
        fleet_retiring_keys=scope["retiring_keys"],
        voter_recovery=dict(roster=roster, path=recovery.name),
    )
    retained = [
        item["ref"]
        for item in copies
        if "quepaxa_history" in item and item["format"] == "directory_key"
    ]
    if retained:
        settings["voter_recovery"]["retained_directories"] = {scope["id"]: retained}
    checkpoint = _roll_recovered_voters(
        cluster,
        table,
        topology,
        documents,
        None,
        settings,
        recovered,
        recovery,
        plan,
        stores,
        approved_keys=sorted(approved),
        retained_dependency=False,
        check_index=check_index,
        expected_snapshot_key=expected_snapshot_key,
        snapshot_voters=snapshot_voters,
        admitted=admitted,
    )
    result, _ = _run_rolling_verification(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
            "--resume-from",
            checkpoint,
            "--dependency-manifest",
            plan,
        ],
    )
    assert result.returncode == 0, (result.stderr, result.stdout[:1500])
    verified = json.loads(result.stdout)
    assert verified["fleet"]["voter_recovery"]["store_count"] == 18
    assert (
        verified["dependency_manifest"]["voter_key_index"]
        == json.loads(checkpoint.read_bytes())["voter_key_index"]
    )
    if expected_snapshot_key:
        # Compare the recovered cut to the independently collected inventory.
        snapshots = {
            item["ref"]: item
            for item in copies
            if item["format"] == "raft_snapshot" or "quepaxa_generation" in item
        }
        seen = set()
        for uses in verified["dependency_manifest"]["voter_key_index"].values():
            for use in uses:
                if "transfer_role" not in use:
                    continue
                ref = use.get("snapshot_ref", use["ref"])
                source = snapshots[ref]
                seen.add(ref)
                assert use["backend"] == cluster.backend
                assert use["voter"] == source["owner"].rsplit("/", 1)[-1]
                assert use["group"] == next(iter(topology[1]))
                if cluster.backend == "raft":
                    assert use["transfer_scope"] == source["transfer_scope"]
                    assert use["snapshot_index"] == source["index"]
                    assert use["snapshot_term"] == source["term"]
                    assert use["package_sha256"] == source["sha256"]
                else:
                    pin = source["quepaxa_generation"]
                    assert use["transfer_scope"] == pin["transfer_scope"]
                    assert use["snapshot_index"] == pin["snapshot_index"]
                    assert use["generation_id"] == pin["id"]
                    assert use["selector_sha256"] == pin["selector_sha256"]
                    assert use["package_sha256"] == source["quepaxa_package_sha256"]
        assert seen == snapshots.keys()
    (manifest,) = verified["dependency_manifest"]["scopes"]
    assert sum("voter_recovery" in item for item in manifest["resources"]) == 18

    # Reclassify the active WAL on one voter as retained. Even a newly
    # pinned plan and matching cold receipt cannot omit this live store.
    partial = json.loads(plan.read_bytes())
    roster = partial["voter_recovery"]
    member = roster["roster"][0]
    (wal,) = (
        ref
        for ref, (_, owner, _) in stores[int(member["voter"])].items()
        if owner.startswith(("antfly/data-raft/wal/", "quepaxa-wal/"))
    )
    del member["stores"][wal]
    roster["retained_directories"] = {member["scope_id"]: [*retained, wal]}
    report = json.loads(recovery.read_bytes())
    (receipt,) = (row for row in report["voters"] if row["voter"] == member["voter"])
    del receipt["stores"][wal]
    live = report["final"][member["cluster"]]["live_inputs"]
    del live[member["voter"]]["stores"][wal]
    omitted = root / "index-omitted-wal.json"
    omitted.write_text(json.dumps(report))
    roster.update(path=omitted.name, sha256=file_sha256(omitted).hex())
    partial_plan = root / "index-omitted-wal-plan.json"
    partial_plan.write_text(json.dumps(partial))
    rejected = subprocess.run(
        [*result.args[:3], "--dependency-manifest", partial_plan],
        capture_output=True,
        timeout=30,
    )
    assert rejected.returncode == 2, rejected.stderr
    blocked = json.loads(rejected.stdout)
    assert "dependency_manifest" not in blocked
    reason = (
        "consensus recovery differs from approved rotation"
        if scope.get("voter_rotations")
        else "live voter directory missing"
    )
    assert reason in blocked["fleet"]["voter_recovery"]["reason"]


def _sample_rolling_placement(cluster, name, groups, stopped=None):
    snapshots = cluster.metadata_snapshots(request_timeout_s=5, annotate_names=False)
    assert len(snapshots) == len(cluster.metadata_admin_urls)
    # Discard the entire attempt on transport failure. The next observation
    # must independently prove every placement and all voter reports.
    if any(snapshot is None for snapshot in snapshots):
        return None
    try:
        return stable_catalog_sample(
            name, groups, snapshots, backend=cluster.backend, offline=stopped
        )
    except VoterReportsPending:
        return None


def test_rolling_placement_discards_partial_samples(monkeypatch):
    from types import SimpleNamespace

    attempts = iter((({"v": 1}, None), (None, {"v": 1}), ({"v": 2}, {"v": 2})))
    cluster = SimpleNamespace(
        metadata_admin_urls=["first", "second"],
        backend="quepaxa",
        metadata_snapshots=lambda **_: list(next(attempts)),
    )

    def verify(name, groups, snapshots, *, backend, offline):
        assert snapshots == [{"v": 2}, {"v": 2}]
        assert offline == 7 and backend == "quepaxa"
        raise ValueError("conflicting voter reports")

    monkeypatch.setitem(globals(), "stable_catalog_sample", verify)
    for _ in range(2):
        assert _sample_rolling_placement(cluster, "cluster", {}, 7) is None
    with pytest.raises(ValueError, match="conflicting voter reports"):
        _sample_rolling_placement(cluster, "cluster", {}, 7)


def _run_rolling_verification(command, output=None):
    # A serving QuePaxa voter can advance even during the directory sync
    # after exclusive rename. Exit 2 never acknowledges that file. Preserve
    # it and rerun the entire audit from the last acknowledged checkpoint
    # under a fresh name, within the original deadline.
    deadline = time.monotonic() + 30
    for attempt in range(4):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("rolling verification deadline expired")
        args = list(command)
        candidate = output
        if output is not None:
            if attempt:
                candidate = output.with_name(
                    f"{output.stem}-retry-{attempt}{output.suffix}"
                )
            if os.path.lexists(candidate):
                raise FileExistsError(candidate)
            args.extend(["--checkpoint-out", candidate])
        result = subprocess.run(args, capture_output=True, timeout=remaining)
        if result.returncode != 2 or attempt == 3:
            return result, candidate
        reply = json.loads(result.stdout)
        cursor_race = reply == {
            "status": "unverified",
            "reason": "QuePaxa application checkpoint changed during fleet reconciliation",
        }
        sampling_race = (
            reply.keys() <= {"status", "plan_sha256", "failures"}
            and reply.get("status") == "unverified"
            and reply.get("failures")
            == [
                {
                    "check": "voter_recovery",
                    "reason": "QuePaxa application checkpoint changed during sampling",
                }
            ]
            and (candidate is None or not os.path.lexists(candidate))
        )
        if not (cursor_race or sampling_race):
            return result, candidate
        time.sleep(0.1 * (attempt + 1))


@pytest.mark.parametrize(
    "mode", ["sampling", "publication", "inventory", "mixed", "busy", "final"]
)
def test_rolling_verification_retries_only_isolated_cursor_races(
    tmp_path, monkeypatch, mode
):
    output = None if mode == "final" else tmp_path / "progress.json"
    calls = []

    def verify(command, *, capture_output, timeout):
        assert capture_output and 0 < timeout <= 30
        calls.append(command)
        if len(calls) > 1 and mode != "busy":
            return subprocess.CompletedProcess(
                command, 0 if mode == "final" else 3, b"{}"
            )
        reply = {
            "status": "unverified",
            "reason": "QuePaxa application checkpoint changed during fleet reconciliation",
        }
        if mode in ("sampling", "mixed"):
            reply = {
                "status": "unverified",
                "plan_sha256": "01" * 32,
                "failures": [
                    {
                        "check": "voter_recovery",
                        "reason": "QuePaxa application checkpoint changed during sampling",
                    }
                ],
            }
            if mode == "mixed":
                reply["failures"].append(
                    {"check": "voter_recovery", "reason": "invalid successor keyring"}
                )
        elif mode == "inventory":
            reply["reason"] = "retirement evidence changed during fleet reconciliation"
            command[-1].write_bytes(b"unverified")
        return subprocess.CompletedProcess(command, 2, json.dumps(reply).encode())

    monkeypatch.setattr(subprocess, "run", verify)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    result, candidate = _run_rolling_verification(["verify"], output)
    if mode in ("sampling", "publication"):
        assert result.returncode == 3 and len(calls) == 2
    elif mode == "final":
        assert result.returncode == 0 and calls == [["verify"], ["verify"]]
        assert candidate is None
    else:
        assert result.returncode == 2 and len(calls) == (4 if mode == "busy" else 1)


def test_rolling_verification_resamples_after_unacknowledged_rename(
    tmp_path, monkeypatch
):
    previous = tmp_path / "previous.json"
    previous.write_bytes(b"acknowledged")
    output = tmp_path / "next.json"
    command = ["verify", "--rotation-progress", "--resume-from", previous, "plan"]
    attempts = []

    def verify(args, *, capture_output, timeout):
        assert args[:-2] == command and args[-2] == "--checkpoint-out"
        candidate = args[-1]
        assert not candidate.exists()
        assert previous.read_bytes() == b"acknowledged"
        attempts.append(candidate)
        if len(attempts) == 1:
            candidate.write_bytes(b"unacknowledged")
            reply = {
                "status": "unverified",
                "reason": "QuePaxa application checkpoint changed during fleet reconciliation",
            }
            return subprocess.CompletedProcess(args, 2, json.dumps(reply).encode())
        candidate.write_bytes(b'{"status":"rotation_progress"}')
        return subprocess.CompletedProcess(args, 3, candidate.read_bytes())

    monkeypatch.setattr(subprocess, "run", verify)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    result, candidate = _run_rolling_verification(command, output)
    assert result.returncode == 3 and candidate.read_bytes() == result.stdout
    assert attempts == [output, candidate] and output != candidate
    assert output.read_bytes() == b"unacknowledged"
    with pytest.raises(FileExistsError):
        _run_rolling_verification(command, output)
    assert len(attempts) == 2


def _rolling_raft_cut_reached(rows, floor, quorum, returning=None):
    if returning is not None:
        return rows[str(returning)]["raft_applied_index"] >= floor
    return sum(row["raft_applied_index"] >= floor for row in rows.values()) >= quorum


def test_rolling_raft_cut_waits_for_the_quorum_then_the_returning_voter():
    rows = {"4": {"raft_applied_index": 19}, "6": {"raft_applied_index": 21}}
    assert not _rolling_raft_cut_reached(rows, 20, 2)
    rows["4"]["raft_applied_index"] = 20
    assert _rolling_raft_cut_reached(rows, 20, 2)
    rows["4"]["raft_applied_index"] = 21
    rows["5"] = {"raft_applied_index": 20}
    assert _rolling_raft_cut_reached(rows, 21, 2)
    assert not _rolling_raft_cut_reached(rows, 21, 2, returning=5)
    rows["5"]["raft_applied_index"] = 21
    assert _rolling_raft_cut_reached(rows, 21, 2, returning=5)


def _roll_recovered_voters(
    cluster,
    table,
    topology,
    documents,
    expected,
    settings,
    recovered,
    recovery,
    plan,
    stores,
    *,
    approved_keys,
    retained_dependency,
    check_index=None,
    admitted=None,
    expected_snapshot_key=None,
    snapshot_voters=None,
):
    """Drive each real restart from a freshly replayed operator checkpoint."""
    utc = "%Y-%m-%dT%H:%M:%SZ"
    nodes = [int(row["voter"]) for row in recovered]
    assert len(set(nodes)) == len(nodes) == 3
    positions = {node: cluster.data_node_ids.index(node) for node in nodes}
    offline = tuple(
        i for i in range(len(cluster.data_procs)) if i not in positions.values()
    )
    assert not offline or admitted is not None
    order = list(map(str, nodes))
    (group,) = topology[1]
    raft = cluster.backend == "raft"
    name = cluster.catalog_incarnation
    groups = {str(group): {"voters": order, "quorum": 2}}

    def observe_placement(stopped=None):
        return _sample_rolling_placement(cluster, name, groups, stopped)

    def observe_membership(stopped=None, *, catch_up=None, floor=0):
        observed = observe_placement(stopped)
        if observed is None:
            return None
        placement, reports = observed
        current_digest = placement_digest(name, groups, placement)
        assert current_digest == membership
        if (
            raft
            and floor
            and not _rolling_raft_cut_reached(
                reports[str(group)], floor, groups[str(group)]["quorum"], catch_up
            )
        ):
            return None
        return current_digest, reports

    def processes():
        cluster.assert_processes_alive(offline_data=offline)
        return {
            str(node): str(cluster.data_procs[positions[node]].pid) for node in nodes
        }

    def read(voters):
        if expected is None:
            indices = {positions[node] for node in voters}
            _assert_group_local_rows(cluster, topology, documents, voters=indices)
            return sorted(voters)
        return _scan_restored_rows(
            cluster, topology, documents, expected, voters=voters
        )

    def scan():
        def ready():
            if admitted is not None:
                if not admitted():
                    return False
            elif cluster.fully_replicated_topology(table, shard_count=1) != topology:
                return False
            return all(
                stable_voter_reports(snapshot, {group: nodes}, backend=cluster.backend)
                for snapshot in cluster.last_metadata_snapshots
            )

        assert wait_until(ready, timeout_s=60)
        snapshots = cluster.last_metadata_snapshots
        assert len(snapshots) == len(cluster.metadata_admin_urls) > 0
        for snapshot in snapshots:
            assert snapshot is not None
            assert _placement_rosters(snapshot, topology[1])[group] == set(nodes)
        return list(map(str, read(set(nodes))))

    def verify_stores(node, receipt):
        assert receipt["voter"] == str(node)
        assert stores[node].keys() == receipt["stores"].keys()
        opened = {}
        for ref, (path, owner, keyring) in stores[node].items():
            verified = _verify_directory_key(
                cluster.cli_binary,
                path,
                owner,
                keyring,
                receipt["stores"][ref]["wrapping_key_id"],
            )
            opened[ref] = {
                "store_id": verified["store_id"],
                "envelope_sha256": verified["sha256"],
                "wrapping_key_id": verified["wrapping_key_id"],
            }
            assert receipt["stores"][ref] == opened[ref], ref
        return opened

    def available(node):
        ids = []
        roles = ["PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT"]
        if not raft:
            roles.append("METADATA")
        for role in roles:
            setting = f"ANTFLY_{cluster.backend.upper()}_{role}_KEYRING"
            path = Path(
                cluster.voter_consensus_keyrings.get(node, {}).get(
                    setting, cluster.process_env[setting]
                )
            )
            if role == "PRIMARY":
                path = cluster.voter_primary_keyrings.get(node, path)
            ids.extend(entry["id"] for entry in json.loads(path.read_bytes())["keys"])
        return sorted(ids)

    def require_sample(observe, phase):
        # Replacement voters may still be publishing their new incarnation.
        # Retry whole observations within the placement admission budget.
        timeout = 90 if not raft and admitted is not None else 30
        sample = wait_until(observe, timeout_s=timeout)
        assert sample is not None, (
            f"{cluster.backend} group {group} has no stable membership sample "
            f"during {phase} after {timeout}s "
            f"{_membership_observation(cluster.last_metadata_snapshots, group, nodes)}"
        )
        return sample

    placement, _ = require_sample(observe_placement, "initial placement")
    membership = placement_digest(name, groups, placement)
    voter_plan = settings["voter_recovery"]
    voter_plan["verify_restart_files"] = True
    voter_plan["rolling"] = {
        name: dict(
            order=order,
            groups=groups,
            membership_format=PLACEMENT_FORMAT,
            placement=placement,
            membership_sha256=membership,
            initial_processes=processes(),
            keyrings={v: approved_keys for v in order},
        )
    }
    report = {"version": 2, "voters": [], "final": {}}
    restart_files = RestartFiles(plan.parent, settings["scopes"])
    key_index = None
    checkpoint = None

    def advance():
        nonlocal checkpoint, key_index
        recovery.write_text(json.dumps(report))
        voter_plan["sha256"] = file_sha256(recovery).hex()
        plan.write_text(json.dumps(settings))
        output = plan.with_name(
            f"step-{len(report['voters'])}-{len(report['final'])}.json"
        )
        command = [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
            "--rotation-progress",
            *(["--resume-from", checkpoint] if checkpoint else []),
        ]
        if checkpoint is None and expected_snapshot_key:
            # Omit only the transfer key from the last affected voter. No
            # restart checkpoint may be issued, even for unaffected peers.
            affected = next(v for v in reversed(order) if v in snapshot_voters)
            incomplete = json.loads(plan.read_bytes())
            incomplete["voter_recovery"]["rolling"][name]["keyrings"][affected].remove(
                expected_snapshot_key
            )
            missing = plan.with_name("missing-transfer-key.json")
            missing.write_text(json.dumps(incomplete))
            denied = subprocess.run(
                [*command, missing, "--checkpoint-out", output],
                capture_output=True,
                timeout=30,
            )
            assert denied.returncode == 2 and not output.exists(), denied.stderr
            assert json.loads(denied.stdout)["failures"] == [
                {
                    "check": "voter_recovery",
                    "reason": "invalid successor keyring for voter",
                }
            ]
        result, output = _run_rolling_verification([*command, plan], output)
        assert result.returncode == 3, (result.stdout, result.stderr, output.exists())
        progress = json.loads(output.read_bytes())
        assert progress == json.loads(result.stdout)
        assert progress["retained_dependency"] is retained_dependency
        if expected_snapshot_key:
            uses = progress["voter_key_index"][expected_snapshot_key]
            assert {
                use["voter"] for use in uses if "transfer_role" in use
            } == snapshot_voters
        if key_index is None:
            key_index = progress["voter_key_index"]
        else:
            assert key_index == progress["voter_key_index"]
        checkpoint = output
        return progress["clusters"][name]

    def later(previous):
        while (stamp := datetime.now(UTC).strftime(utc)) <= previous:
            time.sleep(0.05)
        return stamp

    def data_sample(stopped=None):
        return restart_files.data_checkpoints(
            name, key_index, placement["generations"], offline=stopped
        )

    previous = ""
    for node, receipt in zip(nodes, recovered, strict=True):
        index = positions[node]
        step = advance()
        assert step["next_check"] == "before_restart" and step["voter"] == str(node)
        if expected_snapshot_key:
            assert (expected_snapshot_key in step["required_keys"]) == (
                str(node) in snapshot_voters
            )
        proc = cluster.data_procs[index]
        assert step["expected_before_process"] == str(proc.pid)
        verify_stores(node, receipt)
        started = later(previous)

        def observe_restart():
            ready = scan()
            observed, reports = require_sample(
                observe_membership, f"before restarting {node}"
            )
            return dict(
                **({} if raft else dict(data_checkpoints=data_sample())),
                ready=ready,
                membership_sha256=observed,
                placement_reports=reports,
                keyrings={str(n): available(n) for n in nodes},
                processes=processes(),
            )

        sample, capture = prepare_restart(
            step,
            voter_plan["rolling"][name],
            voter=str(node),
            observe=observe_restart,
            cluster=name,
            key_index=key_index,
            restart_files=restart_files,
            prior_evidence=report["voters"][-1] if report["voters"] else None,
        )
        observed_membership = sample["membership_sha256"]
        before = sample["ready"]
        before_processes = sample["processes"]
        keys = sample["keyrings"][str(node)]
        expected_processes = step["expected_processes"].copy()
        proc.kill()
        proc.wait(timeout=10)
        others = set(nodes) - {node}
        during = sorted(map(str, read(others)), key=int)
        assert during == step["required_placement_survivors"][str(group)]
        # Prove quorum service as well as local availability on both peers.
        _assert_group_local_rows(
            cluster,
            topology,
            documents if expected is None else {"retained": documents["retained"]},
            voters={positions[n] for n in others},
            consistency="read_index",
        )
        verify_stores(node, receipt)
        assert available(node) == keys
        pre_cut = max(
            row["raft_applied_index"]
            for row in sample["placement_reports"][str(group)].values()
        )
        _, during_reports = require_sample(
            lambda: observe_membership(node, floor=pre_cut), f"outage of {node}"
        )
        assert (
            sorted(during_reports[str(group)], key=int)
            == step["required_placement_survivors"][str(group)]
        )
        outage_cut = max(
            row["raft_applied_index"] for row in during_reports[str(group)].values()
        )
        checkpoint_fields = {}
        if not raft:
            assert capture is not None
            checkpoint_fields["data_checkpoints"] = dict(
                before=sample["data_checkpoints"],
                during=require_sample(
                    lambda: capture.during(data_sample(str(node))),
                    f"durable survivor catch-up during outage of {node}",
                ),
            )
        cluster.assert_processes_alive(offline_data=(*offline, index))
        cluster.restart_crashed_node(metadata=False, index=index)
        expected_processes[str(node)] = str(cluster.data_procs[index].pid)
        assert processes() == expected_processes
        after_digest, after_reports = require_sample(
            lambda: observe_membership(catch_up=node, floor=outage_cut),
            f"catch-up of {node}",
        )
        assert after_digest == observed_membership
        if not raft:
            checkpoint_fields["data_checkpoints"]["after"] = require_sample(
                lambda: capture.after(data_sample()), f"durable catch-up of {node}"
            )
        # Confirm the returning process can read locally after it has applied
        # the outage cut. Earlier cold recovery observations cannot cover it.
        after = scan()
        if check_index is not None:
            check_index()
        verify_stores(node, receipt)
        assert available(node) == keys
        confirmations = dict(
            cold_reopen=expected_processes[str(node)] != before_processes[str(node)],
            local_read=str(node) in after,
            quorum_healthy=len(during) >= step["group_quorums"][str(group)],
        )
        assert sorted(confirmations) == step["required_rejoin_checks"]
        assert all(confirmations.values())
        previous = later(started)
        assert processes() == expected_processes
        report["voters"].append(
            dict(
                receipt,
                **confirmations,
                recovered_at=previous,
                restart=dict(
                    **checkpoint_fields,
                    started_at=started,
                    membership_sha256=observed_membership,
                    placement_before=sample["placement_reports"],
                    placement_during=during_reports,
                    placement_after=after_reports,
                    before_process=str(proc.pid),
                    after_process=expected_processes[str(node)],
                    processes_before_sha256=canonical_json_sha256(before_processes),
                    processes_after_sha256=canonical_json_sha256(expected_processes),
                    ready_before=before,
                    ready_during=during,
                    ready_after=after,
                    available_keys=keys,
                ),
            )
        )
    step = advance()
    assert step["next_check"] == "final_local_reads"
    assert processes() == step["expected_processes"]
    reads = scan()
    assert sorted(reads) == step["required_local_reads"]
    live_inputs = {}
    for node, receipt in zip(nodes, recovered, strict=True):
        opened = verify_stores(node, receipt)
        keys = available(node)
        assert keys == voter_plan["rolling"][name]["keyrings"][str(node)]
        live_inputs[str(node)] = dict(stores=opened, available_keys=keys)
    final_membership, final_reports = require_sample(
        observe_membership, "final placement"
    )
    assert final_membership == membership
    verified_at = later(previous)
    assert processes() == step["expected_processes"]
    report["final"][name] = dict(
        membership_sha256=final_membership,
        placement_reports=final_reports,
        **({} if raft else dict(data_checkpoints=data_sample())),
        rollout=recovered[0]["rollout"],
        verified_at=verified_at,
        ready=reads,
        local_reads=reads,
        live_inputs=live_inputs,
        processes=step["expected_processes"].copy(),
    )
    step = advance()
    assert step["next_check"] == "verify_retirement"
    restart_files.check(name, order, key_index)
    assert processes() == step["expected_processes"]
    return checkpoint


def _issue_native_receipt(
    binary, inventory, scope_id, identity, archived, probe, receipt
):
    directory = inventory.parent
    digest = file_sha256(inventory).hex()
    proof = receipt["native_primary_restore"]
    observation = directory / "native-primary-observation.json"
    observation.write_text(
        json.dumps(
            {
                "version": 1,
                "recovery_identity": identity,
                "scope_id": scope_id,
                "inventory_sha256": digest,
                "ref": archived["ref"],
                "sha256": archived["sha256"],
                "recovered_at": receipt["recovered_at"],
                "native_primary_restore": proof,
            }
        )
    )
    local_plan = directory / "native-primary-local-plan.json"
    local_plan.write_text(
        json.dumps(
            {
                "version": 1,
                "recovery_identity": identity,
                "scopes": {
                    scope_id: {
                        "inventory": inventory.name,
                        "inventory_sha256": digest,
                        "probes": {
                            archived["ref"]: {
                                **probe,
                                "report": observation.name,
                                "report_sha256": file_sha256(observation).hex(),
                            }
                        },
                    }
                },
            }
        )
    )
    issued = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts" / "verify_local_backup_recovery.py",
            local_plan,
            "--antfly",
            binary,
            "--scratch-dir",
            directory,
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    summary = json.loads(issued.stdout)
    assert summary == {"version": 2, "recovery_identity": identity, "copies": [receipt]}
    return summary


@both_replication_backends
@pytest.mark.parametrize("backup_format", ["native", "portable"])
def test_distributed_partial_backup_reuses_id_after_cold_catalog(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
    backup_format: str,
) -> None:
    cluster = three_by_three_backup_cluster
    first, second = "partial_backup_source", "partial_backup_later"
    backup_id = "partial-backup-retry"
    repository = cluster.root / "partial-backup-repository"
    repository.mkdir()
    connection = {
        "location": _file_location(repository),
        "connection": BACKUP_CONNECTION,
    }
    request = {
        **connection,
        "backup_id": backup_id,
        "table_names": [first, second],
        "format": backup_format,
    }
    aggregate_path = repository / f"{backup_id}-cluster-metadata.json"

    with requests.Session() as session:

        def create_and_seed(table, title):
            _create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 1}
            )
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            )
            assert topology is not None, cluster.debug_logs()
            _seed_cluster_docs_when_writable(
                cluster, session, table, {"doc:1": {"title": title}}
            )
            return topology

        # Start on the normal coordinator, then resume the same identity
        # through a different public data gateway after catalog recovery.
        recovery_gateway = None

        def submit_backup():
            # Retry only a response proving the selected coordinator did not
            # handle the request. A lost reply may already have published it.
            def submit():
                url = recovery_gateway or cluster.backup_url(timeout_s=30)
                response = session.post(f"{url}/backup", json=request, timeout=30)
                if _is_metadata_not_leader_response(response):
                    return None
                assert response.status_code == 200, (
                    f"backup status={response.status_code} body={response.text}\n"
                    f"{cluster.debug_logs()}"
                )
                return _check_response(response)

            outcome = wait_until(
                submit, timeout_s=45, ready_when=lambda value: value is not None
            )
            assert outcome is not None, cluster.debug_logs()
            return outcome

        def published_backups():
            url = recovery_gateway or cluster.backup_url(timeout_s=30)
            response = session.get(f"{url}/backups", params=connection, timeout=30)
            return [
                entry
                for entry in _check_response(response)["backups"]
                if entry["backup_id"] == backup_id
            ]

        original = {first: create_and_seed(first, "Before the partial attempt")}
        partial = submit_backup()
        assert partial["status"] == "partial", partial
        tables = {entry["name"]: entry for entry in partial["tables"]}
        assert tables[first]["status"] == "completed", tables
        assert tables[second]["status"] == "failed", tables
        assert "not found" in tables[second]["error"], tables
        assert published_backups() == []
        assert not aggregate_path.exists()

        original[second] = create_and_seed(second, "Available for the retry")
        cluster.restart_cold_majority(metadata=True)
        recovery_gateway = cluster.data_api_urls[1]
        assert published_backups() == []
        retried = submit_backup()
        assert retried["status"] == "completed", retried
        assert {entry["name"] for entry in retried["tables"]} == {first, second}
        assert all(entry["status"] == "completed" for entry in retried["tables"])

        listed = published_backups()
        assert len(listed) == 1 and set(listed[0]["tables"]) == {first, second}, listed
        aggregate = json.loads(aggregate_path.read_text(encoding="utf-8"))
        assert {_backup_entry_public_name(entry) for entry in aggregate["tables"]} == {
            first,
            second,
        }
        for entry in aggregate["tables"]:
            table_id, groups = original[_backup_entry_public_name(entry)]
            manifest_path = repository / f"{entry['table_backup_id']}-metadata.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            assert manifest["format"] == backup_format, manifest
            assert int(manifest["table_id"]) == table_id, manifest
            (shard,) = manifest["shards"]
            assert {int(shard["group_id"])} == groups, shard
            snapshot = repository / shard["snapshot_path"]
            if backup_format == "native":
                assert snapshot.is_dir() and any(snapshot.iterdir()), shard
            else:
                assert snapshot.is_file() and snapshot.stat().st_size > 0, shard


@both_replication_backends
def test_distributed_cancel_running_restore_and_retry(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, cancel_first=True
    )


@both_replication_backends
def test_three_by_three_restore_recovers_after_coordinator_crash(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, crash_coordinator=True
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(protect_quepaxa_replica=True)],
    indirect=True,
)
def test_encrypted_quepaxa_restore_resumes_after_same_generation_quorum_loss(
    three_by_three_backup_cluster, record_property
):
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster,
        interrupt_metadata_quorum=True,
        record_protection=record_property,
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(protect_quepaxa_replica=True)],
    indirect=True,
)
def test_encrypted_quepaxa_restore_rejects_superseded_worker(
    three_by_three_backup_cluster, record_property
):
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster,
        pause_coordinator=True,
        record_protection=record_property,
    )


def _take_over_paused_restore(cluster, owner, generation, before, poll_job):
    """Keep the stale worker's memory intact until a new attempt is running."""
    process = cluster.metadata_procs[owner]
    log = cluster.metadata_log_paths[owner]
    offset = log.stat().st_size

    def running_successor():
        current = quepaxa_metadata_assignment(
            cluster.metadata_log_paths, cluster.metadata_procs
        )
        if current is None or current[0] == owner or current[1] <= generation:
            return None
        job = poll_job(cluster.metadata_public_urls[current[0]])
        if job is None:
            return None
        assert job["job_id"] == before["job_id"], job
        assert job["phase"] in ("queued", "running"), job
        if job["phase"] != "running" or job["attempt_id"] <= before["attempt_id"]:
            return None
        if current != quepaxa_metadata_assignment(
            cluster.metadata_log_paths, cluster.metadata_procs
        ):
            return None
        return [current[0] + 1, current[1], job["attempt_id"]]

    process.send_signal(signal.SIGSTOP)
    try:
        resumed = wait_until(running_successor, timeout_s=45, interval_s=0.25)
        assert resumed is not None, cluster.debug_logs()
    finally:
        # Never resume by index or signal a replacement process.
        if process.poll() is None:
            process.send_signal(signal.SIGCONT)

    def dropped_assignment():
        assert process.poll() is None, cluster.debug_logs()
        with log.open("rb") as stream:
            stream.seek(offset)
            return (
                f"QuePaxa metadata work suspended generation={generation}\n".encode()
                in stream.read()
            )

    assert wait_until(dropped_assignment, timeout_s=30), cluster.debug_logs()
    return resumed


@pytest.mark.parametrize(
    "fault",
    ["none", "stale", "completed", "same_attempt", "foreign_job", "no_suspension"],
)
def test_restore_takeover_requires_a_live_new_attempt(monkeypatch, tmp_path, fault):
    from types import SimpleNamespace

    logs = [tmp_path / str(node) for node in (1, 2, 3)]
    for log in logs:
        log.write_text("")
    logs[2].write_text(
        "QuePaxa metadata work suspended generation=7\n"
        "QuePaxa metadata work assigned node=3 generation=7\n"
    )
    processes = [SimpleNamespace(poll=lambda: None) for _ in logs]
    cluster = SimpleNamespace(
        metadata_log_paths=logs,
        metadata_procs=processes,
        metadata_public_urls=["one", "two", "three"],
        debug_logs=lambda: "did not transfer",
    )
    signals = []

    def send(sig):
        signals.append(sig)
        if sig == signal.SIGSTOP:
            # The cleanup must signal the process that actually stopped.
            processes[2] = SimpleNamespace(poll=lambda: None)
            generation = 6 if fault == "stale" else 8
            logs[0].write_text(
                f"QuePaxa metadata work assigned node=1 generation={generation}\n"
            )
        elif fault != "no_suspension":
            with logs[2].open("a") as out:
                out.write("QuePaxa metadata work suspended generation=7\n")

    processes[2].send_signal = send
    before = {"job_id": "job", "attempt_id": 20, "phase": "running"}
    reads = []

    def poll_job(url):
        reads.append(url)
        return {
            "job_id": "other" if fault == "foreign_job" else "job",
            "attempt_id": 20 if fault == "same_attempt" else 21,
            "phase": "succeeded" if fault == "completed" else "running",
        }

    def bounded(callback, *, timeout_s, interval_s=1.0):
        assert 0 < interval_s <= timeout_s <= 45
        return callback()

    monkeypatch.setattr(sys.modules[__name__], "wait_until", bounded)
    with pytest.raises(AssertionError) if fault != "none" else nullcontext():
        result = _take_over_paused_restore(cluster, 2, 7, before, poll_job)
    assert signals == [signal.SIGSTOP, signal.SIGCONT]
    assert reads == ([] if fault == "stale" else ["one"])
    if fault == "none":
        assert result == [1, 8, 21]


@both_replication_backends
def test_distributed_cluster_restore_rejects_damage_and_can_restore_healthy_selection(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, damage_sibling=True
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(data_voters=5)],
    indirect=True,
)
def test_five_voter_cluster_backup_restore_overwrites_public_table(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, overwrite=True
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(data_voters=5, protect_quepaxa_replica=True)],
    indirect=True,
)
def test_encrypted_five_voter_cluster_restore_reopens_every_replica(
    three_by_three_backup_cluster, record_property
):
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, overwrite=True, record_protection=record_property
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(data_voters=6, protect_quepaxa_replica=True)],
    indirect=True,
)
def test_encrypted_quepaxa_restore_verifies_each_shard_roster(
    three_by_three_backup_cluster, record_property
):
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster,
        overwrite=True,
        record_protection=record_property,
        spread=True,
    )


def _backup_source_docs() -> dict:
    return {
        "0:backup": {
            "title": "Three by Three Alpha",
            "content": "low range backup and restore coverage",
        },
        "8:backup": {
            "title": "Three by Three Middle",
            "content": "middle range backup and restore coverage",
        },
        "z:backup": {
            "title": "Three by Three Omega",
            "content": "high range backup and restore coverage",
        },
    }


@both_replication_backends
def test_published_restore_merges_online(three_by_three_backup_cluster):
    _exercise_online_document_merge(
        three_by_three_backup_cluster, restore_before_merge=True
    )


@_replication_backends(automatic_split_bytes=32 * 1024, shard_limits=(3, 4))
def test_published_restore_splits_under_write_load(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    with requests.Session() as session:
        table, table_id = _three_by_three_cluster_backup_restore(
            cluster, session=session
        )
        split, rows = _prepare_oversized_split(cluster, session, table, restored=True)
        assert split[0] == table_id
        expected = {**_backup_source_docs(), **rows}
        for endpoint in cluster.data_api_urls:
            assert_workload_state(session, endpoint, table, table_id, rows=expected)


@_replication_backends(automatic_split_bytes=32 * 1024, shard_limits=(3, 4))
def test_published_restore_splits_middle_range_and_recovers_cold_quorums(
    three_by_three_backup_cluster,
):
    _exercise_cold_split_writes(
        three_by_three_backup_cluster,
        write_before_restart=False,
        cold_catalog=True,
        restored=True,
    )


def _three_by_three_cluster_backup_restore(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
    *,
    damage_sibling: bool = False,
    crash_coordinator: bool = False,
    interrupt_metadata_quorum: bool = False,
    pause_coordinator: bool = False,
    record_protection: Callable[[str, str], None] | None = None,
    spread: bool = False,
    cancel_first: bool = False,
    overwrite: bool = False,
    cold_restart_after_backup: bool = False,
    session: requests.Session | None = None,
) -> tuple[str, int]:
    cluster = three_by_three_backup_cluster
    table_name = f"metadata_leader_backup_{time.time_ns()}"
    backup_id = f"metadata-leader-backup-{time.time_ns()}"
    if session is None:
        session = requests.Session()
    session.headers["Content-Type"] = "application/json"
    session.headers["Connection"] = "close"

    data_api_url = cluster.data_api_urls[0]
    if spread:
        cluster._enroll_store_roots()
    create = (
        _create_cluster_table_when_admitted if spread else _create_full_roster_table
    )
    replicas = 3 if spread else len(cluster.data_node_ids)
    create(
        cluster,
        session,
        table_name,
        {"num_shards": 3, "description": "backup and restore docs"},
    )

    original_topology = wait_until(
        lambda: cluster.fully_replicated_topology(table_name, replica_count=replicas),
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert original_topology is not None, (
        f"table did not reach full replication before backup\n{cluster.debug_logs()}"
    )
    original_table_id, original_group_ids = original_topology
    if spread:
        source_rosters = _restore_rosters(cluster, original_group_ids, replicas)
        # QuePaxa sends the backup to the first data node. Exercise the
        # remote pin path even when it hosts another shard of the same table.
        assert any(
            cluster.data_node_ids[0] not in nodes for nodes in source_rosters.values()
        ), source_rosters

    source_docs = _backup_source_docs()
    batch = _seed_cluster_docs_when_writable(cluster, session, table_name, source_docs)
    if batch is not None:
        assert batch["inserted"] == len(source_docs)
    assert wait_until(
        lambda: (
            True
            if all(
                (doc := _lookup_doc_from_url(session, data_api_url, table_name, key))
                is not None
                and doc.get("title") == expected["title"]
                for key, expected in source_docs.items()
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    ), cluster.debug_logs()

    if spread:
        # This gateway cannot satisfy a complete scan from its own mounts.
        # Check routing before restore as well as after cold recovery.
        assert_strong_scan(session, data_api_url, table_name, source_docs)

    verify_checkpoint_cut = cold_restart_after_backup or overwrite
    checkpoint_hits = {
        "alpha": ["0:backup"],
        "middle": ["8:backup"],
        "omega": ["z:backup"],
        "tailupdate": [],
        "tailinsert": [],
    }
    if verify_checkpoint_cut:
        create_recovery_index(session, data_api_url, table_name)
        assert_recovery_index(
            session, data_api_url, table_name, expected=checkpoint_hits
        )

    backup_tables = [table_name]
    sibling = f"a_damaged_backup_sibling_{time.time_ns()}"
    sibling_topology = None
    if damage_sibling:
        _create_cluster_table_when_admitted(
            cluster, session, sibling, {"num_shards": 3}
        )
        sibling_topology = wait_until(
            lambda: cluster.fully_replicated_topology(sibling),
            timeout_s=90.0,
            interval_s=0.5,
        )
        assert sibling_topology is not None, cluster.debug_logs()
        backup_tables.insert(0, sibling)

    # The registered repository remains owned by the live cluster: its
    # background reclaimer can publish a cursor even after restore completes.
    # Cluster teardown stops every process before deleting this directory.
    backup_dir = tempfile.mkdtemp(prefix="backup-repository-", dir=cluster.root)
    backup = None
    last_response: requests.Response | None = None
    for _ in range(3):
        coordinator_url = cluster.backup_url(timeout_s=30.0)
        try:
            response = session.post(
                f"{coordinator_url}/backup",
                json={
                    "backup_id": backup_id,
                    "location": _file_location(backup_dir),
                    "connection": BACKUP_CONNECTION,
                    "table_names": backup_tables,
                },
                timeout=30,
            )
        except requests.RequestException as exc:
            cluster.metadata_snapshots()
            raise AssertionError(
                f"metadata backup request failed: {exc}\n{cluster.debug_logs()}"
            ) from exc
        if _is_metadata_not_leader_response(response):
            last_response = response
            continue
        assert response.status_code == 200, (
            f"backup_status={response.status_code} body={response.text}\n"
            f"{cluster.debug_logs()}"
        )
        backup = _check_response(response)
        break
    assert backup is not None, (
        f"metadata leader stayed unavailable for backup after retries; "
        f"last_response={last_response.text if last_response is not None else None}\n{cluster.debug_logs()}"
    )

    assert backup["backup_id"] == backup_id
    assert backup["status"] == "completed", f"backup={backup}\n{cluster.debug_logs()}"
    assert {table["name"] for table in backup["tables"]} == set(backup_tables)
    repository = Path(backup_dir)
    aggregate = json.loads(
        (repository / f"{backup_id}-cluster-metadata.json").read_text(encoding="utf-8")
    )
    assert [
        _backup_entry_public_name(entry) for entry in aggregate["tables"]
    ] == backup_tables
    manifests = {
        _backup_entry_public_name(entry): json.loads(
            (repository / f"{entry['table_backup_id']}-metadata.json").read_text(
                encoding="utf-8"
            )
        )
        for entry in aggregate["tables"]
    }
    table_manifest = manifests[table_name]
    assert len(table_manifest["shards"]) == 3
    assert len({int(shard["group_id"]) for shard in table_manifest["shards"]}) == 3
    routed_source_groups = set()
    for key in source_docs:
        matching_shards = [
            shard
            for shard in table_manifest["shards"]
            if key >= shard["start_key"]
            and (shard.get("end_key") is None or key < shard["end_key"])
        ]
        assert len(matching_shards) == 1, (
            f"source key {key!r} did not resolve to exactly one backup shard: "
            f"{matching_shards!r}"
        )
        routed_source_groups.add(int(matching_shards[0]["group_id"]))
    assert len(routed_source_groups) == len(source_docs), (
        "backup acceptance documents must exercise a non-empty payload in every shard"
    )
    assert all(
        (Path(backup_dir) / shard["snapshot_path"]).is_file()
        for shard in table_manifest["shards"]
    )

    assert {
        int(shard["group_id"]) for shard in table_manifest["shards"]
    } == original_group_ids

    inserted_after_cut = "z:post-checkpoint"
    if verify_checkpoint_cut:
        changes = {
            "0:backup": {"title": "tailupdate"},
            inserted_after_cut: {"title": "tailinsert"},
        }
        deleted_after_cut = ("8:backup",)
        receipt = _batch_cluster_docs_when_writable(
            cluster, session, table_name, inserts=changes, deletes=deleted_after_cut
        )
        if receipt is not None:
            assert receipt["status"] == "committed", receipt
        live_rows = {**source_docs, **changes}
        del live_rows["8:backup"]
        assert_workload_state(
            session,
            data_api_url,
            table_name,
            original_table_id,
            rows=live_rows,
            deleted_keys=deleted_after_cut,
        )
        assert_recovery_index(
            session,
            data_api_url,
            table_name,
            expected={
                **checkpoint_hits,
                "alpha": [],
                "middle": [],
                "tailupdate": ["0:backup"],
                "tailinsert": [inserted_after_cut],
            },
        )

    if not overwrite:
        _delete_cluster_table_and_observe(
            cluster, session, table_name, original_table_id, original_group_ids
        )

    if sibling_topology is not None:
        sibling_id, sibling_groups = sibling_topology
        _delete_cluster_table_and_observe(
            cluster, session, sibling, sibling_id, sibling_groups
        )
        # Keep the manifest valid while removing one pinned artifact.
        (repository / manifests[sibling]["shards"][0]["snapshot_path"]).unlink()
        head = json.loads(
            (repository / ".antfly-backup-attempt-head.json").read_text(
                encoding="utf-8"
            )
        )
        (repository / ".antfly-incomplete" / f"{head['attempt_id']}.json").unlink()

    if cold_restart_after_backup:
        # Reopen the repository after killing both service roles. The source
        # table is already gone, so only the published checkpoint can supply it.
        for metadata in (True, False):
            cluster.restart_cold_majority(metadata=metadata)
            cluster.restart_crashed_node(metadata=metadata, index=0)

    assignments = []

    def run_restore(restore_payload: dict, attempt: str, *, cancel=False) -> dict:
        restore_coordinator_url = None
        last_response = None
        # A lost admission acknowledgement is not a rejected restore. Reuse one
        # explicit key through leader changes so recovery cannot create two jobs.
        restore_headers = {"Idempotency-Key": f"restore-{backup_id}-{attempt}"}
        unknown_job_id = None
        next_voter = 0
        if (crash_coordinator or pause_coordinator) and cluster.backend == "quepaxa":
            worker = wait_until(
                cluster.quepaxa_metadata_work_owner_once,
                timeout_s=30,
                ready_when=lambda index: index is not None,
            )
            assert worker is not None, cluster.debug_logs()
            # Any voter can admit the restore, independently of who runs it.
            next_voter = (worker + 1) % len(cluster.metadata_public_urls)

        def admit_restore() -> requests.Response | None:
            nonlocal last_response, restore_coordinator_url, unknown_job_id, next_voter
            if cluster.backend == "quepaxa":
                coordinator_url = cluster.metadata_public_urls[next_voter]
                next_voter = (next_voter + 1) % len(cluster.metadata_public_urls)
            else:
                coordinator_url = cluster.metadata_leader_public_url(timeout_s=30.0)
            try:
                response = session.post(
                    f"{coordinator_url}/restore",
                    json=restore_payload,
                    headers=restore_headers,
                    timeout=10,
                )
            except requests.RequestException:
                return None
            last_response = response
            if _is_metadata_not_leader_response(response):
                return None
            admitted_id = _restore_admission_job_id(
                response, restore_headers["Idempotency-Key"], unknown_job_id
            )
            if response.status_code == 503:
                unknown_job_id = admitted_id
                return None
            restore_coordinator_url = coordinator_url
            return response

        job_id = None
        last_jobs = {}
        offline_metadata = None
        previous_attempt = None

        def poll_job(api_url: str) -> dict | None:
            try:
                response = session.get(f"{api_url}/restore/jobs/{job_id}", timeout=2)
            except requests.RequestException:
                return None
            if response.status_code == 503:
                return None
            try:
                job = _check_response(response)
            except AssertionError as exc:
                cluster.metadata_snapshots()
                raise AssertionError(
                    f"restore job poll failed: {exc}; last_jobs={last_jobs!r}\n"
                    f"{cluster.debug_logs()}"
                ) from exc
            last_jobs[api_url] = job
            return job

        def started_restore() -> dict | None:
            job = poll_job(restore_coordinator_url)
            if job is None:
                return None
            assert job["phase"] not in ("succeeded", "failed", "cancelled"), job
            return job if job["attempt_id"] > 0 else None

        def interrupt_quorum(owner_index, generation):
            log = cluster.metadata_log_paths[owner_index]
            assignment = (
                f"QuePaxa metadata work assigned node={owner_index + 1} generation="
            )
            prior = log.read_text()
            suspended = f"QuePaxa metadata work suspended generation={generation}"
            paused_followers = []
            try:
                for index, proc in enumerate(cluster.metadata_procs):
                    if index != owner_index:
                        proc.send_signal(signal.SIGSTOP)
                        paused_followers.append(proc)
                assert wait_until(
                    lambda: suspended in log.read_text()[len(prior) :], timeout_s=30
                ), cluster.debug_logs()
            finally:
                for proc in paused_followers:
                    proc.send_signal(signal.SIGCONT)
            assert wait_until(
                lambda: f"{assignment}{generation}\n" in log.read_text()[len(prior) :],
                timeout_s=45,
            ), cluster.debug_logs()

        def recovered_restore() -> dict | None:
            cluster.assert_processes_alive(offline_metadata=offline_metadata)
            for index, api_url in enumerate(cluster.metadata_public_urls):
                if index == offline_metadata:
                    continue
                if (job := poll_job(api_url)) is not None:
                    return job
            return None

        # Pause the data endpoints before admission so the worker cannot
        # complete the restore before cancellation or coordinator loss.
        paused = []
        try:
            if (
                crash_coordinator
                or cancel
                or interrupt_metadata_quorum
                or pause_coordinator
            ):
                for proc in cluster.data_procs:
                    proc.send_signal(signal.SIGSTOP)
                    paused.append(proc)
            restore_response = wait_until(admit_restore, timeout_s=60.0, interval_s=0.5)
            assert restore_response is not None, (
                "metadata owner stayed unavailable for restore after retries; "
                f"last_response={last_response.text if last_response is not None else None}\n"
                f"{cluster.debug_logs()}"
            )
            assert restore_coordinator_url is not None
            assert restore_response.status_code == 202, restore_response.text
            owner_index = cluster.metadata_public_urls.index(restore_coordinator_url)
            if cluster.backend == "quepaxa":
                anonymous = requests.get(
                    f"{cluster.metadata_admin_urls[owner_index]}/db/v1/restore/jobs",
                    timeout=5,
                )
                assert anonymous.status_code in (401, 403), anonymous.text
            job_id = _check_response(restore_response).get("job_id")
            assert isinstance(job_id, str) and job_id
            if interrupt_metadata_quorum or pause_coordinator:
                before_outage = wait_until(
                    started_restore,
                    ready_when=lambda job: (
                        job is not None and job["phase"] == "running"
                    ),
                    timeout_s=30,
                    interval_s=0.1,
                )
                assert before_outage is not None, cluster.debug_logs()
                previous_attempt = before_outage["attempt_id"]
                assert before_outage["job_id"] == job_id, before_outage
                worker = quepaxa_metadata_assignment(
                    cluster.metadata_log_paths, cluster.metadata_procs
                )
                assert worker is not None, cluster.debug_logs()
                owner_index, generation = worker
                assignments.append([owner_index + 1, generation, previous_attempt])
                if pause_coordinator:
                    assignments.append(
                        _take_over_paused_restore(
                            cluster, owner_index, generation, before_outage, poll_job
                        )
                    )
                else:
                    interrupt_quorum(owner_index, generation)
            if cancel:
                running = wait_until(started_restore, timeout_s=30, interval_s=0.1)
                assert running is not None, cluster.debug_logs()
                response = session.delete(
                    f"{restore_coordinator_url}/restore/jobs/{job_id}", timeout=10
                )
                assert response.status_code == 200, response.text
                assert response.json()["job_id"] == job_id
            if crash_coordinator:
                before_crash = wait_until(started_restore, timeout_s=30, interval_s=0.1)
                assert before_crash is not None, cluster.debug_logs()
                previous_attempt = before_crash["attempt_id"]
                if cluster.backend == "quepaxa":
                    owner_index = wait_until(
                        cluster.quepaxa_metadata_work_owner_once,
                        timeout_s=30,
                        ready_when=lambda index: index is not None,
                    )
                    assert owner_index is not None, cluster.debug_logs()
                owner = cluster.metadata_procs[owner_index]
                owner.kill()
                owner.wait(timeout=10)
                offline_metadata = owner_index
                recovered = wait_until(recovered_restore, timeout_s=45, interval_s=0.25)
                assert recovered is not None, cluster.debug_logs()
                assert recovered["job_id"] == job_id, recovered
                assert recovered["phase"] not in ("succeeded", "failed", "cancelled"), (
                    recovered
                )
        finally:
            for proc in paused:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGCONT)

        def terminal_restore() -> dict | None:
            cluster.assert_processes_alive(offline_metadata=offline_metadata)
            candidate_urls = [
                restore_coordinator_url,
                *(
                    url
                    for url in cluster.metadata_public_urls
                    if url != restore_coordinator_url
                ),
            ]
            for api_url in candidate_urls:
                if (
                    offline_metadata is not None
                    and api_url == cluster.metadata_public_urls[offline_metadata]
                ):
                    continue
                job = poll_job(api_url)
                if job is not None and job["phase"] in (
                    "succeeded",
                    "failed",
                    "cancelled",
                ):
                    if offline_metadata is not None or pause_coordinator:
                        # A recovered attempt must leave one discoverable job,
                        # even after a suspended worker rejoins.
                        page = session.get(
                            f"{api_url}/restore/jobs",
                            params={"phase": job["phase"]},
                            timeout=5,
                        )
                        if page.status_code == 503:
                            continue
                        jobs = _check_response(page)["jobs"]
                        assert [row["job_id"] for row in jobs] == [job_id], jobs
                        assert jobs[0]["attempt_id"] == job["attempt_id"], jobs
                        assert jobs[0]["phase"] == job["phase"], jobs
                    return job
            return None

        restore_job = wait_until(terminal_restore, timeout_s=120.0, interval_s=0.1)
        if restore_job is None:
            cluster.metadata_snapshots()
        assert restore_job is not None, (
            f"restore job {job_id} did not finish; last_jobs={last_jobs!r}\n"
            f"{cluster.debug_logs()}"
        )
        if crash_coordinator or interrupt_metadata_quorum or pause_coordinator:
            assert restore_job["job_id"] == job_id, restore_job
            assert restore_job["attempt_id"] > previous_attempt, restore_job
        if pause_coordinator:
            assert restore_job["attempt_id"] >= assignments[-1][2], restore_job
            # An old in-flight attempt cannot replace or duplicate the decision.
            successor = cluster.metadata_public_urls[assignments[-1][0] - 1]
            final = wait_until(lambda: poll_job(successor), timeout_s=30)
            assert final is not None, cluster.debug_logs()
            for field in ("job_id", "attempt_id", "phase", "result"):
                assert final[field] == restore_job[field], final
        if offline_metadata is not None:
            cluster.restart_crashed_node(metadata=True, index=offline_metadata)
        return restore_job

    restore_payload = {
        "backup_id": backup_id,
        "location": _file_location(backup_dir),
        "connection": BACKUP_CONNECTION,
        "restore_mode": "overwrite" if overwrite else "fail_if_exists",
    }
    if damage_sibling:
        damaged = run_restore(restore_payload, "damaged")
        assert damaged["phase"] == "failed", damaged
        assert damaged["error"] == "BackupIntegrityFailure", damaged
        restore_payload["table_names"] = [table_name]

    if cancel_first:
        cancelled = run_restore(restore_payload, "cancel", cancel=True)
        assert cancelled["phase"] == "cancelled", cancelled
        # Lose every in-memory attempt and retry cancellation through
        # another process before admitting a new restore for the same table.
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_crashed_node(metadata=True, index=0)

        def replay_cancellation():
            for base in cluster.metadata_public_urls:
                response = session.delete(
                    f"{base}/restore/jobs/{cancelled['job_id']}", timeout=5
                )
                if response.status_code == 503:
                    continue
                assert response.status_code == 200, response.text
                return response.json()
            return None

        replay = wait_until(replay_cancellation, timeout_s=30)
        assert replay is not None, cluster.debug_logs()
        for field in ("phase", "job_id", "attempt_id"):
            assert replay[field] == cancelled[field], replay
        absent = session.get(f"{data_api_url}/tables/{table_name}", timeout=10)
        assert absent.status_code == 404, absent.text

    restore_job = run_restore(restore_payload, "healthy")
    assert restore_job["phase"] == "succeeded", (
        f"restore={restore_job}\n{cluster.debug_logs()}"
    )
    if cancel_first:
        assert restore_job["job_id"] != cancelled["job_id"]
    restore = restore_job["result"]
    assert restore["status"] == "completed"
    assert restore["committed_table_count"] == 1
    assert restore["failed_table_count"] == 0

    assert wait_until(
        lambda: cluster.refresh_table_identity(table_name, session), timeout_s=30
    )
    restored_topology = wait_until(
        lambda: cluster.fully_replicated_topology(table_name, replica_count=replicas),
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert restored_topology is not None, (
        f"restored table did not reach full replication\n{cluster.debug_logs()}"
    )
    restored_table_id, restored_group_ids = restored_topology
    # The new physical owner fences cleanup from the previous table and
    # remains distinct even when restore replaces an existing binding.
    assert restored_table_id != original_table_id
    assert len(restored_group_ids) == 3
    assert restored_group_ids.isdisjoint(original_group_ids), (
        "restore reused source shard groups: "
        f"source={original_group_ids}, restored={restored_group_ids}"
    )
    if overwrite and cluster.backend == "quepaxa":
        assert wait_until(
            lambda: cluster.table_absent_on_all_metadata_nodes(
                table_name, original_table_id, original_group_ids
            ),
            timeout_s=30,
        ), cluster.debug_logs()

    if record_protection is not None:
        rosters = _restore_rosters(cluster, restored_group_ids, replicas)
        before_restart = _verify_voter_ranges(
            cluster, restored_topology, source_docs, rosters
        )
        for process in cluster.data_procs:
            process.kill()
        for process in cluster.data_procs:
            process.wait(timeout=10)
        stopped = _assert_quepaxa_table_protection(
            cluster,
            restored_group_ids,
            tuple(doc["content"].encode() for doc in source_docs.values()),
            rosters=rosters,
        )
        cluster.restart_crashed_nodes(
            metadata=False, indices=range(len(cluster.data_procs))
        )
        assert wait_until(
            lambda: (
                cluster.fully_replicated_topology(table_name, replica_count=replicas)
                == restored_topology
            ),
            timeout_s=90,
        ), cluster.debug_logs()
        cold = _restore_rosters(cluster, restored_group_ids, replicas)
        assert cold == rosters
        _assert_group_local_rows(cluster, restored_topology, source_docs, rosters=cold)
        after_restart = _verify_voter_ranges(
            cluster, restored_topology, source_docs, cold
        )
        assert after_restart == before_restart
        record_protection(
            "quepaxa_restore",
            json.dumps(
                {
                    "assignments": assignments,
                    "terminal_attempt": restore_job["attempt_id"],
                    "placements": sorted(
                        [g, voter] for g in rosters for voter in rosters[g]
                    ),
                    "verified_directories": len(stopped),
                    "cold": sorted([g, voter] for g in cold for voter in cold[g]),
                    "rows": [before_restart, after_restart],
                }
            ),
        )

    for api_url in cluster.data_api_urls:
        assert_workload_state(
            session,
            api_url,
            table_name,
            restored_table_id,
            rows=source_docs,
            deleted_keys=(inserted_after_cut,) if verify_checkpoint_cut else (),
        )
        assert_strong_scan(session, api_url, table_name, source_docs)
        if verify_checkpoint_cut:
            assert_recovery_index(
                session, api_url, table_name, expected=checkpoint_hits
            )

    assert wait_until(
        lambda: cluster.restore_progress_cleared(table_name) or None,
        timeout_s=30.0,
        interval_s=0.25,
    ), f"completed restore progress was not retired\n{cluster.debug_logs()}"
    return table_name, restored_table_id


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    # Restored generations require protected application snapshot transfer
    # on a retained quorum before a predecessor may seal.
    [_quepaxa_backend(repair_placements=True, protect_quepaxa_replica=True)],
    indirect=True,
)
def test_quepaxa_drain_relocates_published_restore(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    table, table_id = _three_by_three_cluster_backup_restore(cluster)
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table), timeout_s=30
    )
    assert topology is not None, cluster.debug_logs()
    assert topology[0] == table_id
    _exercise_quepaxa_drain_and_cold_recovery(
        cluster,
        table,
        topology,
        _backup_source_docs(),
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(repair_placements=True, automatic_split_bytes=32 * 1024)],
    indirect=True,
)
def test_quepaxa_drain_relocates_published_split(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    table = f"relocate_split_{time.time_ns()}"
    with requests.Session() as session:
        topology, rows = _prepare_oversized_split(cluster, session, table)
    snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
    expected = {}
    for shard in snapshot["ranges"]:
        if int(shard["group_id"]) not in topology[1]:
            continue
        key = next(
            key
            for key in rows
            if key >= shard["start_key"]
            and (shard["end_key"] is None or key < shard["end_key"])
        )
        expected[key] = rows[key]
    assert len(expected) == 2, (expected, topology)
    _exercise_quepaxa_drain_and_cold_recovery(cluster, table, topology, expected)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            repair_placements=True,
            protect_quepaxa_replica=True,
            automatic_split_bytes=32 * 1024,
            shard_limits=(3, 4),
        )
    ],
    indirect=True,
)
@pytest.mark.parametrize("disjoint", [False, True], ids=["single", "disjoint"])
def test_quepaxa_drain_relocates_split_restore(three_by_three_backup_cluster, disjoint):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    with requests.Session() as session:
        table, table_id = _three_by_three_cluster_backup_restore(
            cluster, session=session
        )
        topology, rows = _prepare_oversized_split(
            cluster, session, table, restored=True, prefix="8"
        )
    assert topology[0] == table_id
    _exercise_quepaxa_drain_and_cold_recovery(
        cluster, table, topology, {**_backup_source_docs(), **rows}, disjoint=disjoint
    )


class _QuePaxaDrain:
    def __init__(self, cluster: ThreeByThreeBackupCluster, groups: set[int]):
        self.cluster = cluster
        self.groups = groups
        self.survivors = set(cluster.data_node_ids)
        self.logs = []

    def diagnostics(self):
        return self.cluster.debug_logs() + "".join(
            "\n" + _read_log_tail(path) for path in self.logs
        )

    def replace_voter(self, stack, offset, draining):
        from test_scaling import (
            _metadata_mutation_once,
            _retry_metadata_mutation_until_admitted,
        )

        cluster, groups = self.cluster, self.groups
        survivors = self.survivors
        replacement = cluster.data_node_ids.stop + offset
        shutdown = f"/internal/v1/nodes/{draining}/shutdown"

        frontend = stack.enter_context(cluster.additional_data_frontend(offset=offset))
        self.logs.append(frontend[1])
        survivors.remove(draining)
        survivors.add(replacement)
        assert wait_until(
            lambda: any(
                int(store["node_id"]) == replacement
                for store in cluster.metadata_snapshot(0, request_timeout_s=5)["stores"]
            ),
            timeout_s=30,
        ), self.diagnostics()
        cluster._enroll_store_roots((replacement,))
        _retry_metadata_mutation_until_admitted(
            lambda: _metadata_mutation_once(
                cluster.metadata_admin_urls,
                "PUT",
                shutdown,
                operation="drain a voter after a topology change",
                json_body={"type": "remove", "reason": "topology recovery e2e"},
            )
        )
        observations = {}

        def drained():
            for peer, admin in enumerate(cluster.metadata_admin_urls):
                try:
                    progress = requests.get(
                        admin + shutdown, headers=internal_service_headers(), timeout=2
                    )
                    if not progress.ok:
                        observations[peer] = (progress.status_code, progress.text[:256])
                        continue
                    shutdown_status = progress.json()
                    snapshot = cluster.metadata_snapshot(peer, request_timeout_s=5)
                except (requests.ConnectionError, requests.Timeout) as error:
                    observations[peer] = type(error).__name__
                    continue
                rosters = {group: set() for group in groups}
                for intent in snapshot["placement_intents"]:
                    record = intent["record"]
                    group = int(record["group_id"])
                    if group in groups and intent["serving_state"] == "serving":
                        rosters[group].add(int(record["local_node_id"]))
                observations[peer] = (shutdown_status, rosters)
                if shutdown_status["safe_to_terminate"] and all(
                    nodes == survivors for nodes in rosters.values()
                ):
                    assert not snapshot.get("reallocation_request"), snapshot.get(
                        "reallocation_request"
                    )
                    return True
            return False

        if not wait_until(drained, timeout_s=120, interval_s=0.5):
            pytest.fail(
                f"voter drain did not converge: {observations!r}\n{self.diagnostics()}"
            )
        return frontend


def _exercise_quepaxa_drain_and_cold_recovery(
    cluster: ThreeByThreeBackupCluster,
    table: str,
    topology: tuple[int, set[int]],
    expected_rows: dict[str, dict],
    *,
    disjoint: bool = False,
) -> None:
    table_id, groups = topology
    drain = _QuePaxaDrain(cluster, groups)

    if disjoint:
        # Capture the receipt before replacing any voter. A later update
        # makes replay distinguishable from returning the original outcome.
        key = "8:000"
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
        (group,) = (
            int(entry["group_id"])
            for entry in snapshot["ranges"]
            if int(entry["table_id"]) == table_id
            and entry["start_key"] <= key
            and (entry["end_key"] is None or key < entry["end_key"])
        )
        assert group in groups
        headers = {"Idempotency-Key": f"{group}:before-serial-drain"}
        original = {"sync_level": "write", "inserts": {key: {"title": "original"}}}
        # Split activation can explicitly abort a conflicting attempt.
        # Use the shared admission rules and keep the same request identity.
        with requests.Session() as session:
            receipt = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=original["inserts"],
                idempotency_key=headers["Idempotency-Key"],
            )
        assert receipt is not None and receipt["status"] == "committed", receipt
        later = {key: {"title": "later update"}}
        with requests.Session() as session:
            _batch_cluster_docs_when_writable(cluster, session, table, inserts=later)
        expected_rows = {**expected_rows, **later}

    with ExitStack() as stack:
        base, _, first = drain.replace_voter(stack, 0, max(cluster.data_node_ids))
        if disjoint:
            successors = []
            for offset, draining in enumerate(reversed(cluster.data_node_ids[:-1]), 1):
                base, _, proc = drain.replace_voter(stack, offset, draining)
                successors.append(proc)
            assert drain.survivors.isdisjoint(cluster.data_node_ids)
            # Remove every original process and one successor. Only the last
            # two replacements can now answer a quorum read or accept writes.
            for proc in [*cluster.data_procs, first]:
                proc.kill()
                proc.wait(timeout=10)
        else:
            cluster.restart_cold_majority(metadata=False, voters=(1,))
        with requests.Session() as client:
            try:
                assert_workload_state(client, base, table, table_id, rows=expected_rows)
            except AssertionError as error:
                raise AssertionError(f"{error}\n{drain.diagnostics()}") from error
            if disjoint:
                endpoint = f"{base}/tables/{table}/batch"
                replay = client.post(
                    endpoint, json=original, headers=headers, timeout=30
                )
                assert replay.status_code == 201 and replay.json() == receipt, (
                    replay.text
                )
                conflict = client.post(
                    endpoint,
                    json={"deletes": list(later), "sync_level": "write"},
                    headers=headers,
                    timeout=30,
                )
                assert (
                    conflict.status_code == 409 and "already used" in conflict.text
                ), conflict.text
                assert_workload_state(client, base, table, table_id, rows=later)
                # No live copy can supply a missed handoff. Reopen just the
                # final quorum at its enrolled addresses and replay again.
                for proc in successors:
                    proc.kill()
                for proc in successors:
                    proc.wait(timeout=10)
                for offset in range(1, len(successors) + 1):
                    base, _, _ = stack.enter_context(
                        cluster.additional_data_frontend(offset=offset)
                    )
                assert_workload_state(client, base, table, table_id, rows=expected_rows)
                replay = client.post(
                    f"{base}/tables/{table}/batch",
                    json=original,
                    headers=headers,
                    timeout=30,
                )
                assert replay.status_code == 201 and replay.json() == receipt, (
                    replay.text
                )
                assert_workload_state(client, base, table, table_id, rows=later)
            response = client.post(
                f"{base}/tables/{table}/batch",
                json={
                    "inserts": {"replacement-write": {"title": "new row"}},
                    "sync_level": "write",
                },
                timeout=30,
            )
            assert response.ok, (response.text, drain.diagnostics())
            assert_workload_state(
                client,
                base,
                table,
                table_id,
                rows={"replacement-write": {"title": "new row"}},
            )


@_replication_backends(protect_primary=True)
@pytest.mark.parametrize("backup_format", ["portable", "native", "native-legacy-tree"])
def test_three_by_three_mixed_relational_restore_survives_coordinator_and_owner_crash(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
    backup_format: str,
) -> None:
    """Verify restored documents, indexed row values, and row versions after crashes."""
    cluster = three_by_three_backup_cluster
    if cluster.backend == "quepaxa":
        cluster._enroll_store_roots()
    legacy_tree = backup_format == "native-legacy-tree"
    suffix = time.time_ns()
    document_table, relational_table = f"mixed_docs_{suffix}", f"mixed_rows_{suffix}"
    tables = (document_table, relational_table)
    schema = {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "tenant": {"type": "integer"},
                        "id": {"type": "integer"},
                        "price": {"type": "integer"},
                        "active": {"type": "boolean"},
                    },
                    "required": ["tenant", "id", "price", "active"],
                    "additionalProperties": False,
                }
            }
        },
        "relational_indexes": [
            {
                "name": "active_price",
                "keys": [
                    {"column": "tenant"},
                    {
                        "expression": {
                            "op": "multiply",
                            "args": [
                                {"op": "column", "column": "price"},
                                {"op": "literal", "type": "integer", "value": "2"},
                            ],
                        },
                        "result_type": "integer",
                    },
                    {"column": "id"},
                ],
                "include_columns": ["price"],
                "where": [{"column": "active", "op": "eq", "value": True}],
            }
        ],
    }
    query = {
        "index": "active_price",
        "fields": ["id", "price"],
        "limit": 4096,
        "conditions": [{"column": "active", "op": "eq", "value": True}],
        "lower": {"values": [1]},
        "upper": {"values": [1]},
    }
    with requests.Session() as session:
        session.headers.update(
            {"Content-Type": "application/json", "Connection": "close"}
        )
        source_topologies = {}
        for table in tables:
            definition = {"num_shards": 3}
            if table == relational_table:
                definition["schema"] = schema
            _create_cluster_table_when_admitted(cluster, session, table, definition)
            source_topologies[table] = wait_until(
                lambda table=table: cluster.fully_replicated_topology(table),
                timeout_s=90,
                interval_s=0.5,
            )
            assert source_topologies[table] is not None, cluster.debug_logs()
        table_contract = _check_response(
            session.get(
                f"{cluster.data_api_urls[0]}/tables/{relational_table}", timeout=10
            )
        )
        query["schema_version"] = table_contract["schema"]["version"]
        relational_rows = {
            f"{prefix}:{i:03}": {
                "tenant": 1,
                "id": group * 12 + i,
                "price": 100 + group * 12 + i,
                "active": i % 3 != 0,
            }
            for group, prefix in enumerate(("0", "8", "z"))
            for i in range(12)
        }
        documents = {
            f"{prefix}:doc": {
                "title": prefix,
                "body": "ordinary document survives mixed restore",
            }
            for prefix in ("0", "8", "z")
        }
        _seed_cluster_docs_when_writable(cluster, session, document_table, documents)
        # The server assigns epoch zero to the initial schema. Exercise both
        # public typed boundaries against that actual epoch, not a fixture-made
        # schema update that would conceal zero/absence admission mistakes.
        first_key = next(iter(relational_rows))
        typed_mutation = {
            "schema_version": query["schema_version"],
            "mutations": [
                {
                    "key": first_key,
                    "expected_version": "0",
                    "row": relational_rows[first_key],
                }
            ],
            "sync_level": "write",
        }
        mismatched_mutation = session.post(
            f"{cluster.data_api_urls[0]}/tables/{relational_table}/rows/mutate",
            json={**typed_mutation, "schema_version": query["schema_version"] + 1},
            timeout=30,
        )
        assert mismatched_mutation.status_code == 409, mismatched_mutation.text
        mutation = session.post(
            f"{cluster.data_api_urls[0]}/tables/{relational_table}/rows/mutate",
            json=typed_mutation,
            timeout=30,
        )
        assert mutation.status_code == 201, mutation.text
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            relational_table,
            {key: row for key, row in relational_rows.items() if key != first_key},
        )

        mismatched_query = session.post(
            f"{cluster.data_api_urls[0]}/tables/{relational_table}/rows/query",
            json={**query, "schema_version": query["schema_version"] + 1},
            timeout=10,
        )
        assert mismatched_query.status_code == 409, mismatched_query.text

        last_index_response = None

        def indexed_rows(api_url: str) -> list[dict] | None:
            nonlocal last_index_response
            try:
                response = session.post(
                    f"{api_url}/tables/{relational_table}/rows/query",
                    json=query,
                    timeout=3,
                )
            except requests.RequestException as exc:
                last_index_response = repr(exc)
                return None
            last_index_response = (response.status_code, response.text[:2000])
            if response.status_code in (404, 409, 503):
                return None
            assert response.status_code == 200, response.text
            return [json.loads(line) for line in response.text.splitlines() if line]

        expected_keys = {key for key, row in relational_rows.items() if row["active"]}

        def complete_indexed_rows(api_url: str) -> list[dict] | None:
            rows = indexed_rows(api_url)
            return (
                rows
                if rows is not None and {row["_id"] for row in rows} == expected_keys
                else None
            )

        source_rows = wait_until(
            lambda: complete_indexed_rows(cluster.data_api_urls[0]),
            timeout_s=90,
            interval_s=0.5,
        )
        assert source_rows is not None, (
            f"last_index_response={last_index_response}\n{cluster.debug_logs()}"
        )
        source_versions = {row["_id"]: row["version"] for row in source_rows}
        expected_sql_rows = [
            [str(row["id"]), str(row["price"])]
            for row in sorted(relational_rows.values(), key=lambda row: row["id"])
        ]

        def read_sql_rows(api_url: str) -> list[list[str]] | None:
            try:
                response = session.post(
                    f"{api_url}/sql",
                    json={
                        "statement": f'SELECT id, price FROM "{relational_table}" ORDER BY id'
                    },
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if response.status_code in (503, 504):
                return None
            return _check_response(response)["rows"]

        assert (
            wait_until(
                lambda: read_sql_rows(cluster.data_api_urls[0]),
                timeout_s=30,
                interval_s=0.25,
            )
            == expected_sql_rows
        ), cluster.debug_logs()

        backup_dir = Path(
            tempfile.mkdtemp(prefix="mixed-repository-", dir=cluster.root)
        )
        backup_id = f"mixed-{suffix}"
        repository = {
            "backup_id": backup_id,
            "location": _file_location(backup_dir),
            "connection": BACKUP_CONNECTION,
        }
        try:
            backup_response = session.post(
                f"{cluster.backup_url(timeout_s=30)}/backup",
                json={
                    **repository,
                    "table_names": list(tables),
                    "format": "native" if legacy_tree else backup_format,
                },
                timeout=60,
            )
        except requests.RequestException as exc:
            raise AssertionError(
                f"backup transport failed: {exc}\n{cluster.debug_logs()}"
            ) from exc
        assert backup_response.status_code == 200, (
            f"backup_status={backup_response.status_code} body={backup_response.text}\n"
            f"{cluster.debug_logs()}"
        )
        backup = _check_response(backup_response)
        assert backup["status"] == "completed", backup
        assert {table["name"] for table in backup["tables"]} == set(tables)
        if legacy_tree:
            aggregate = json.loads(
                (backup_dir / f"{backup_id}-cluster-metadata.json").read_text()
            )
            for entry in aggregate["tables"]:
                path = backup_dir / f"{entry['table_backup_id']}-metadata.json"
                table_manifest = json.loads(path.read_text())
                for shard in table_manifest["shards"]:
                    assert shard.pop("native_manifest_size_bytes") > 0
                    assert len(shard.pop("native_manifest_sha256")) == 64
                    assert len(shard["artifact_sha256"]) == 64
                    if cluster.backend == "quepaxa":
                        assert (
                            backup_dir
                            / shard["snapshot_path"]
                            / "primary-lsm"
                            / "directory.key"
                        ).is_file()
                path.write_text(json.dumps(table_manifest))
        for table in tables:
            response = session.delete(
                f"{cluster.data_api_urls[0]}/tables/{table}", timeout=30
            )
            assert response.status_code == 204, response.text
            topology = source_topologies[table]
            assert wait_until(
                lambda table=table, topology=topology: (
                    cluster.table_absent_on_all_metadata_nodes(table, *topology)
                ),
                timeout_s=30,
                interval_s=0.25,
            ), cluster.debug_logs()

        # Stop every owner before admission to deterministically prevent the
        # restore from completing between its 202 receipt and coordinator kill.
        # Metadata keeps quorum and the API request still crosses its real route.
        if cluster.backend == "quepaxa":
            coordinator = wait_until(
                cluster.quepaxa_metadata_work_owner_once,
                timeout_s=30,
                interval_s=0.25,
                ready_when=lambda index: index is not None,
            )
            assert coordinator is not None, cluster.debug_logs()
        else:
            leader_id = cluster.metadata_stable_leader_id(timeout_s=30)
            assert leader_id is not None, cluster.debug_logs()
            coordinator = leader_id - 1
        for proc in cluster.data_procs:
            proc.send_signal(signal.SIGSTOP)
        try:
            response = session.post(
                f"{cluster.metadata_public_urls[coordinator]}/restore",
                json={**repository, "restore_mode": "fail_if_exists"},
                timeout=30,
            )
            assert response.status_code == 202, response.text
            job_id = response.json()["job_id"]
            cluster.metadata_procs[coordinator].kill()
            cluster.metadata_procs[coordinator].wait(timeout=10)
            if cluster.backend == "quepaxa":
                successors = [
                    base
                    for index, base in enumerate(cluster.metadata_public_urls)
                    if index != coordinator
                ]
            else:
                successor_id = cluster.metadata_leader_id(timeout_s=30)
                assert successor_id is not None, cluster.debug_logs()
                successor = successor_id - 1
                assert successor != coordinator, cluster.debug_logs()
                successors = [cluster.metadata_public_urls[successor]]

            def read_recovered_job() -> dict | None:
                for base in successors:
                    try:
                        result = session.get(f"{base}/restore/jobs/{job_id}", timeout=2)
                    except requests.RequestException:
                        continue
                    if result.status_code != 503:
                        return _check_response(result)
                return None

            recovered = wait_until(read_recovered_job, timeout_s=30, interval_s=0.25)
            assert recovered is not None, cluster.debug_logs()
            assert recovered["job_id"] == job_id, recovered
            assert recovered["phase"] not in ("succeeded", "failed", "cancelled"), (
                recovered
            )
            cluster.restart_crashed_node(metadata=True, index=coordinator)
        finally:
            for proc in cluster.data_procs:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGCONT)

        last_restore_observations: dict[str, object] = {}

        def terminal() -> dict | None:
            cluster.assert_processes_alive()
            for base in cluster.metadata_public_urls:
                try:
                    response = session.get(f"{base}/restore/jobs/{job_id}", timeout=2)
                except requests.RequestException as exc:
                    last_restore_observations[base] = {"transport_error": str(exc)}
                    continue
                last_restore_observations[base] = {
                    "status": response.status_code,
                    "body": response.text[:16384],
                }
                if response.status_code in (404, 503):
                    continue
                result = _check_response(response)
                if result["phase"] in ("succeeded", "failed", "cancelled"):
                    return result
            return None

        completed = wait_until(terminal, timeout_s=180, interval_s=0.25)
        assert completed is not None and completed["phase"] == "succeeded", (
            f"job={completed} last_restore_observations={last_restore_observations}\n"
            f"{cluster.debug_logs()}"
        )
        assert completed["result"]["committed_table_count"] == 2, completed
        assert completed["result"]["failed_table_count"] == 0, completed
        assert completed["published_table_count"] == 2, completed
        assert completed["completed_table_count"] == 2, completed
        assert completed["durability_pending_table_count"] == 0, completed
        for table in tables:
            assert wait_until(
                lambda table=table: cluster.refresh_table_identity(table), timeout_s=30
            )
            current = wait_until(
                lambda table=table: cluster.fully_replicated_topology(table),
                timeout_s=90,
                interval_s=0.5,
            )
            assert current is not None and current[1].isdisjoint(
                source_topologies[table][1]
            )

        # Crash a real storage process, retain the other two voters, and prove
        # index reads remain available before reopening its physical replicas.
        cluster.data_procs[0].kill()
        cluster.data_procs[0].wait(timeout=10)
        assert wait_until(
            lambda: complete_indexed_rows(cluster.data_api_urls[1]),
            timeout_s=45,
            interval_s=0.25,
        ), cluster.debug_logs()
        cluster.restart_crashed_node(metadata=False, index=0)

        def assert_restored_tables(base):
            restored_rows = wait_until(
                lambda base=base: complete_indexed_rows(base),
                timeout_s=60,
                interval_s=0.25,
            )
            assert restored_rows is not None
            assert {row["_id"] for row in restored_rows} == expected_keys
            assert {
                row["_id"]: row["version"] for row in restored_rows
            } == source_versions
            assert (
                wait_until(
                    lambda base=base: read_sql_rows(base),
                    timeout_s=30,
                    interval_s=0.25,
                )
                == expected_sql_rows
            ), cluster.debug_logs()
            for item in restored_rows:
                original = relational_rows[item["_id"]]
                assert item["row"] == {"id": original["id"], "price": original["price"]}
            for key, expected in documents.items():
                assert (
                    wait_until(
                        lambda base=base, key=key: _lookup_doc_from_url(
                            session, base, document_table, key
                        ),
                        timeout_s=30,
                        interval_s=0.25,
                    )
                    == expected
                )

        for base in cluster.data_api_urls:
            assert_restored_tables(base)

        # Reopen a majority of the restored owners from disk and use the
        # backed-up row version for a fresh conditional mutation.
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        survivors = cluster.data_api_urls[1:]
        for base in survivors:
            assert_restored_tables(base)

        key = next(iter(source_versions))
        updated = {
            **relational_rows[key],
            "price": relational_rows[key]["price"] + 1000,
        }
        update = {
            "schema_version": query["schema_version"],
            "mutations": [
                {"key": key, "expected_version": source_versions[key], "row": updated}
            ],
            "sync_level": "write",
        }
        mutation_path = f"/tables/{relational_table}/rows/mutate"
        response = session.post(
            f"{survivors[0]}{mutation_path}", json=update, timeout=30
        )
        assert response.status_code == 201, (response.text, cluster.debug_logs())

        stale_update = {
            **update,
            "mutations": [
                {
                    **update["mutations"][0],
                    "row": {**updated, "price": updated["price"] + 1},
                }
            ],
        }
        stale = session.post(
            f"{survivors[1]}{mutation_path}", json=stale_update, timeout=30
        )
        assert stale.status_code == 409, (stale.text, cluster.debug_logs())
        assert stale.json() == {"error": "batch transaction conflicted"}, stale.text
        updated_versions = set()
        for base in survivors:
            rows = wait_until(
                lambda base=base: complete_indexed_rows(base),
                timeout_s=60,
                interval_s=0.25,
            )
            assert rows is not None, cluster.debug_logs()
            (updated_row,) = (row for row in rows if row["_id"] == key)
            assert updated_row["row"] == {
                "id": updated["id"],
                "price": updated["price"],
            }
            updated_versions.add(updated_row["version"])
            assert {
                row["_id"]: row["version"] for row in rows if row["_id"] != key
            } == {
                row_key: version
                for row_key, version in source_versions.items()
                if row_key != key
            }
        assert (
            len(updated_versions) == 1 and source_versions[key] not in updated_versions
        )

        # Retain the cold-quorum assertions above. Bring back the remaining
        # voters before admitting a new index decoder and publication job.
        cluster.restart_crashed_node(metadata=True, index=0)
        cluster.restart_crashed_node(metadata=False, index=0)
        restored_sql_rows = wait_until(
            lambda: read_sql_rows(cluster.data_api_urls[0]),
            timeout_s=30,
            interval_s=0.25,
        )
        assert restored_sql_rows is not None, cluster.debug_logs()
        index = "restored_tenant_id_idx"
        ddl = session.post(
            f"{survivors[0]}/sql",
            json={
                "statement": f'CREATE UNIQUE INDEX {index} ON "{relational_table}" (tenant, id)'
            },
            timeout=30,
        )
        assert ddl.status_code in (200, 202), (ddl.text, cluster.debug_logs())
        assert _wait_for_relational_index_publication(
            session,
            survivors[1],
            relational_table,
            index,
            ("tenant", "id"),
            ddl.json()["ddl_receipt"],
            cluster=cluster,
        ), (ddl.text, cluster.debug_logs())


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize(
    ("source_backend", "target_backend", "backup_format", "source_encrypted"),
    [
        pytest.param("raft", "quepaxa", "portable", False, id="raft-portable"),
        pytest.param("raft", "quepaxa", "native", False, id="raft-native"),
        pytest.param(
            "raft", "quepaxa", "encrypted-portable", False, id="raft-encrypted-portable"
        ),
        pytest.param(
            "quepaxa",
            "raft",
            "encrypted-portable",
            True,
            id="quepaxa-encrypted-portable",
        ),
        pytest.param(
            "quepaxa",
            "quepaxa",
            "encrypted-portable",
            False,
            id="quepaxa-plaintext-to-encrypted",
        ),
    ],
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
def test_cross_backend_table_recovery(
    tmp_path,
    monkeypatch,
    source_backend,
    target_backend,
    backup_format,
    source_encrypted,
    storage_mode,
):
    from encrypted_volumes import encrypted_disk

    with (
        encrypted_disk("cross-backend-recovery")
        if target_backend == "raft"
        else nullcontext((tmp_path, None))
    ) as (work, volume_offline):
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            source_backend,
            target_backend,
            backup_format,
            source_encrypted,
            storage_mode,
            volume_offline,
        )


_RAFT_ROLL_ORDERS = ("metadata-first", "data-first", "node-order", "leader-first")


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize(
    "source_backend,target_backend", [("raft", "quepaxa"), ("quepaxa", "raft")]
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
def test_encrypted_replica_handoff(
    request, monkeypatch, source_backend, target_backend, storage_mode
):
    """Move only a rewrapped archive between independently encrypted clusters."""
    from encrypted_volumes import encrypted_disk

    with encrypted_disk("encrypted-handoff") as (work, offline):
        assert work.is_mount()
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            source_backend,
            target_backend,
            "encrypted-portable",
            True,
            storage_mode,
            offline,
            indexed_handoff=storage_mode == "document",
            raft_recipient=target_backend == "raft",
            protect_raft_replica=target_backend == "raft",
        )
    record_volume_evidence(request)


@e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize(
    "source_backend",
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
def test_encrypted_lost_volume_recovery(
    request, monkeypatch, source_backend, storage_mode
):
    """Export from the surviving quorum after a permanent voter disk loss."""
    from encrypted_volumes import encrypted_disk

    with encrypted_disk("lost-voter-recovery") as (work, offline):
        assert work.is_mount()
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            source_backend,
            "raft",
            "encrypted-portable",
            True,
            storage_mode,
            offline,
            raft_recipient=True,
            protect_raft_replica=True,
            indexed_handoff=storage_mode == "document",
            lose_source_volume=True,
        )
    record_volume_evidence(request)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(protect_quepaxa_replica=True)],
    indirect=True,
)
@pytest.mark.parametrize("scope", ["table", "cluster", "forwarded-table"])
def test_quepaxa_first_backup_requires_decoder_activation(
    three_by_three_backup_cluster,
    scope,
):
    cluster = three_by_three_backup_cluster
    table = "first_backup"
    repository = cluster.root / "first-backup-repository"
    repository.mkdir()
    connection = {
        "connection": BACKUP_CONNECTION,
        "location": _file_location(repository),
    }
    with requests.Session() as session, ExitStack() as stack:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology
        docs = {"row": {"body": "first backup"}}
        _seed_cluster_docs_when_writable(cluster, session, table, docs)
        _assert_group_local_rows(cluster, topology, docs)
        # A gateway outside the placement must preserve the owner's
        # explicit pre-proposal refusal, even after a forwarding hop.
        base = cluster.data_api_urls[0]
        if scope == "forwarded-table":
            base, _, _ = stack.enter_context(cluster.additional_data_frontend())
        lost = cluster.data_procs[2]
        lost.kill()
        lost.wait(timeout=10)
        url = (
            f"{base}/backup" if scope == "cluster" else f"{base}/tables/{table}/backup"
        )
        payload = {**connection, "backup_id": "unactivated", "format": "portable"}
        if scope == "cluster":
            payload["table_names"] = [table]
        response = session.post(url, json=payload, timeout=30)
        assert response.status_code == 503, (
            response.status_code,
            response.text[:180],
            cluster.debug_logs(),
        )
        assert response.json()["code"] == "backup_decoder_unavailable"
        listed = _check_response(
            session.get(f"{base}/backups", params=connection, timeout=10)
        )
        assert listed["backups"] == []
        cluster.restart_crashed_node(metadata=False, index=2)
        _assert_group_local_rows(cluster, topology, docs)
        # The first attempt must leave the table writable and release its
        # reservation before a fresh request can activate the decoder.
        _batch_cluster_docs_when_writable(
            cluster, session, table, inserts={"another": {"body": "recovered"}}
        )
        completed = session.post(url, json=payload, timeout=45)
        assert completed.status_code == (200 if scope == "cluster" else 201), (
            completed.text[:180]
        )
        if scope == "cluster":
            assert completed.json()["status"] == "completed"


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    not os.environ.get("ANTFLY_RELEASED_RAFT_BIN"),
    reason="set ANTFLY_RELEASED_RAFT_BIN to a released plaintext Raft CLI",
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize("roll_order", _RAFT_ROLL_ORDERS)
@pytest.mark.parametrize("shard_count", [1, 3], ids=["single", "multi"])
def test_released_plaintext_raft_rolling_upgrade(
    monkeypatch, storage_mode, roll_order, shard_count
):
    """Require the original plaintext roster to recover before migrating bytes."""
    from encrypted_volumes import encrypted_image

    released = resolve_binary_path(os.environ["ANTFLY_RELEASED_RAFT_BIN"])
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    assert not os.path.samefile(released, current)
    with encrypted_image("raft-rolling") as work:
        monkeypatch.setenv("TMPDIR", str(work))
        with _rolled_plaintext_raft(
            work,
            released,
            current,
            "rolling_fixture",
            storage_mode,
            roll_order,
            shard_count,
        ) as (cluster, _, _):
            cluster.assert_processes_alive()


def _cold_restart_raft_roster(cluster):
    processes = [*cluster.data_procs, *cluster.metadata_procs]
    for process in processes:
        process.kill()
    for process in processes:
        process.wait(timeout=10)
    cluster.restart_crashed_nodes(
        metadata=True, indices=range(len(cluster.metadata_procs))
    )
    assert cluster.metadata_stable_leader_id(timeout_s=30) is not None
    cluster.restart_crashed_nodes(
        metadata=False, indices=range(len(cluster.data_procs))
    )


@e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize("order", ["metadata-first", "data-first"])
def test_released_plaintext_raft_verifier_upgrade(
    monkeypatch, request, pinned_plaintext_writer, storage_mode, order
):
    """Keep real release root identities through a hybrid upgrade and cold restart."""
    from encrypted_volumes import encrypted_image, record_volume_evidence

    released = pinned_plaintext_writer
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    prior = {}
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def status(url, identity):
        return requests.post(
            f"{url}/store-roots/enrollment-status", json=identity, auth=auth, timeout=10
        )

    def observe_release(cluster):
        incarnation = cluster.last_metadata_snapshots[0]["status"][
            "metadata_incarnation"
        ]
        url = cluster.metadata_leader_public_url(timeout_s=30)
        for node in cluster.data_node_ids:
            proof = _store_root_proof(
                released, cluster._data_volume(node), node, incarnation
            )
            identity = proof["identity"]
            assert "pq_key_id" not in identity and "mldsa87" not in proof
            assert _check_response(status(url, identity)) == identity
            prior[node] = proof

    with encrypted_image("raft-verifier-upgrade") as work:
        monkeypatch.setenv("TMPDIR", str(work))
        with _rolled_plaintext_raft(
            work,
            released,
            current,
            "root_upgrade",
            storage_mode,
            order,
            1,
            observe_release=observe_release,
        ) as (cluster, retained, rejected):
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            assert set(prior) == set(cluster.data_node_ids)
            url = cluster.metadata_leader_public_url(timeout_s=30)
            upgraded = {}
            for node, original in prior.items():
                old = original["identity"]
                assert _check_response(status(url, old)) == old
                proof = _store_root_proof(
                    current,
                    cluster._data_volume(node),
                    node,
                    old["metadata_incarnation"],
                )
                identity = proof["identity"]
                assert identity["pq_key_id"]
                assert {k: v for k, v in identity.items() if k != "pq_key_id"} == old
                _enroll_store_root_once(requests, url, proof)
                upgraded[node] = identity
            assert len({row["pq_key_id"] for row in upgraded.values()}) == len(prior)

            # Lose every in-memory pin. The released proof cannot be
            # resubmitted as a new enrollment after the upgrade.
            topology = cluster.fully_replicated_topology("root_upgrade", shard_count=1)
            assert topology
            _cold_restart_raft_roster(cluster)
            url = cluster.metadata_leader_public_url(timeout_s=30)
            _assert_group_local_rows(
                cluster,
                topology,
                {**retained, **dict.fromkeys(rejected)},
                consistency="read_index",
            )
            for node, identity in upgraded.items():
                assert _check_response(status(url, identity)) == identity
                replay = requests.post(
                    f"{url}/store-roots/enroll", json=prior[node], auth=auth, timeout=10
                )
                assert replay.status_code == 400, replay.text
                assert _check_response(status(url, identity)) == identity
                assert (
                    _store_root_proof(
                        current,
                        cluster._data_volume(node),
                        node,
                        identity["metadata_incarnation"],
                    )["identity"]
                    == identity
                )
    record_volume_evidence(request)


@contextmanager
def _rolled_plaintext_raft(
    work,
    released,
    current,
    table,
    storage_mode,
    roll_order,
    shard_count,
    *,
    observe_release=None,
):
    """Keep the verified plaintext source alive for an optional encrypted transfer."""
    with requests.Session() as session:
        cluster = ThreeByThreeBackupCluster(released, backend="raft", root_parent=work)
        try:
            definition = {"num_shards": shard_count}
            if storage_mode == "relational":
                definition["schema"] = _indexed_body_schema()
            _create_cluster_table_when_admitted(cluster, session, table, definition)

            def topology():
                return cluster.fully_replicated_topology(table, shard_count=shard_count)

            original = wait_until(topology, timeout_s=90)
            assert original, cluster.debug_logs()
            # Choose restart order and ingress by the first range. Each
            # multi-range batch is one request against all three groups.
            ranges = sorted(
                (
                    item
                    for item in cluster.last_metadata_snapshots[0]["ranges"]
                    if item["table_id"] == original[0]
                ),
                key=lambda item: item["start_key"],
            )
            assert {item["group_id"] for item in ranges} == original[1]
            group = ranges[0]["group_id"]
            prefixes = ("",) if shard_count == 1 else ("0:", "8:", "z:")

            def rows(*names):
                result = {}
                for prefix, item in zip(prefixes, ranges, strict=True):
                    for name in names:
                        key = prefix + name
                        assert item["start_key"] <= key
                        assert item["end_key"] is None or key < item["end_key"]
                        result[key] = {"body": "indexed_" + secrets.token_hex(24)}
                return result

            # Keep one untouched row per shard alongside the overwritten row.
            before = rows("before", "unchanged")
            _seed_cluster_docs_when_writable(cluster, session, table, before)
            primaries = list(cluster.root.rglob("table-db"))
            assert len(primaries) == 3 * shard_count
            assert not any((path / "directory.key").exists() for path in primaries)
            if observe_release is not None:
                observe_release(cluster)
            cluster.metadata_command_prefix = (current, "metadata")
            cluster.data_command_prefix = (current, "data")
            retained = before.copy()
            rejected_rows = {}
            roles = [(True, cluster.metadata_procs), (False, cluster.data_procs)]
            if roll_order == "data-first":
                roles.reverse()
            upgraded_data = set()
            upgraded_metadata = set()
            for metadata, processes in roles:
                order = list(range(len(processes)))
                if metadata:
                    leader = cluster.metadata_stable_leader_id(timeout_s=30)
                    assert leader is not None, cluster.debug_logs()
                    incumbent = leader - 1
                else:
                    leader = cluster.wait_for_group_leader(group)["leader_store_id"]
                    incumbent = cluster.data_node_ids.index(int(leader))
                if not metadata and roll_order == "leader-first":
                    # Exercise a mixed cohort after election even if the old
                    # leader happens to have the highest numbered node.
                    order.remove(incumbent)
                    order.insert(0, incumbent)
                elif metadata or roll_order != "node-order":
                    order.remove(incumbent)
                    order.append(incumbent)
                for index in order:
                    process = processes[index]
                    process.kill()
                    process.wait(timeout=10)
                    cluster.restart_crashed_node(metadata=metadata, index=index)
                    # Stored placement can still be visible through an election.
                    # Require a stable live leader before advancing the roll.
                    assert (
                        cluster.metadata_stable_leader_id(timeout_s=30) is not None
                    ), cluster.debug_logs()
                    assert wait_until(lambda: topology() == original, timeout_s=90), (
                        cluster.debug_logs()
                    )
                    # A healthy leader can conceal a follower that lost a
                    # previous mixed-version write. Check before writing again.
                    if not metadata:
                        _assert_group_local_rows(
                            cluster, original, retained, voters=[index]
                        )
                    role = "metadata" if metadata else "data"
                    step = f"{role}-{index}"
                    changes = rows(step, "progress")
                    # A stale projection can be readable before the new term
                    # has a quorum. Require a read-index barrier before using
                    # the reported route for a non-replayable mutation.
                    if not metadata:
                        _assert_group_local_rows(
                            cluster,
                            original,
                            before,
                            voters=[index],
                            consistency="read_index",
                        )
                    active = cluster.wait_for_group_leader(group)["leader_store_id"]
                    # Separate replication compatibility from forwarding a
                    # new request envelope to a released leader.
                    target = cluster.data_node_ids.index(int(active))
                    if (
                        not metadata
                        and os.getenv("ANTFLY_QUALIFY_MIXED_FORWARDING") == "1"
                    ):
                        target = index
                    if metadata:
                        upgraded_metadata.add(index)
                    else:
                        upgraded_data.add(index)
                    # An upgraded coordinator needs both the participant
                    # fence and decision admission from current metadata.
                    # An all-released metadata roster cannot authorize the
                    # first atomic batch even after every data voter rolls.
                    mixed_data = 0 < len(upgraded_data) < len(cluster.data_procs)
                    if (
                        shard_count > 1
                        and not metadata
                        and (mixed_data or not upgraded_metadata)
                    ):
                        denied = rows(f"denied-{step}")
                        rejected_rows.update(denied)
                        base = f"{cluster.data_api_urls[index]}/tables/{table}"
                        rejected = session.post(
                            f"{base}/batch",
                            json={"sync_level": "write", "inserts": denied},
                            timeout=15,
                        )
                        assert _precommit_batch_retry_delay(rejected) is not None, (
                            rejected.text
                        )
                        assert (
                            rejected.json()["code"] == "transaction_precommit_aborted"
                        )
                        for key in denied:
                            response = session.get(
                                f"{base}/documents/{key}", timeout=10
                            )
                            assert response.status_code == 404, response.status_code
                        _assert_group_local_rows(cluster, original, retained)
                    # A metadata election can move admission between old
                    # and new leaders. Keep the denied request intact and
                    # use independent per-shard writes until both sets roll.
                    if (
                        shard_count > 1
                        and upgraded_data
                        and (
                            mixed_data
                            or len(upgraded_metadata) < len(cluster.metadata_procs)
                        )
                    ):
                        batches = [
                            {k: v for k, v in changes.items() if k.startswith(prefix)}
                            for prefix in prefixes
                        ]
                    else:
                        batches = [changes]
                    for batch in batches:
                        _seed_cluster_docs_when_writable(
                            cluster,
                            session,
                            table,
                            batch,
                            api_url=cluster.data_api_urls[target],
                        )
                    retained.update(changes)
                    _assert_group_local_rows(cluster, original, retained)
            after = rows("after")
            _seed_cluster_docs_when_writable(cluster, session, table, after)
            retained.update(after)
            _assert_group_local_rows(cluster, original, retained)
            # Upsert the original key on a pre-registry schema.
            changed = rows("before")
            _seed_cluster_docs_when_writable(cluster, session, table, changed)
            retained.update(changed)

            def verify_roll():
                _assert_group_local_rows(
                    cluster, original, {**retained, **dict.fromkeys(rejected_rows)}
                )
                if storage_mode == "relational":
                    version = _check_response(
                        session.get(
                            f"{cluster.data_api_urls[0]}/tables/{table}", timeout=10
                        )
                    )["schema"]["version"]
                    _assert_indexed_relational_rows(
                        cluster, session, table, version, retained, fields=("body",)
                    )

            verify_roll()
            # Remove every in-memory copy at once. Only the original
            # plaintext roots and the upgraded binaries survive this cut.
            _cold_restart_raft_roster(cluster)
            assert wait_until(lambda: topology() == original, timeout_s=90), (
                cluster.debug_logs()
            )
            # Local reads can succeed while groups are still electing leaders. A
            # portable export pins a live cohort on every shard. Require a fresh
            # read-index barrier in each group before handing the roots to backup.
            _assert_group_local_rows(
                cluster, original, changed, consistency="read_index"
            )
            verify_roll()
            assert all(
                path.is_dir() and not (path / "directory.key").exists()
                for path in primaries
            )
            yield cluster, retained, rejected_rows
        except pytest.fail.Exception as exc:
            exc.add_note(cluster.debug_logs())
            raise
        finally:
            cluster.stop()


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    not os.environ.get("ANTFLY_RELEASED_RAFT_BIN"),
    reason="set ANTFLY_RELEASED_RAFT_BIN to a released plaintext Raft CLI",
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize("target_backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("roll_order", _RAFT_ROLL_ORDERS)
def test_released_plaintext_raft_rolling_encrypted_transfer(
    monkeypatch, storage_mode, target_backend, roll_order
):
    """Export the actual post-upgrade roots, including the mixed-version writes."""
    from encrypted_volumes import encrypted_disk

    released = resolve_binary_path(os.environ["ANTFLY_RELEASED_RAFT_BIN"])
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    assert not os.path.samefile(released, current)
    monkeypatch.setenv("ANTFLY_QUALIFY_MIXED_FORWARDING", "1")
    with encrypted_disk("rolled-to-keyed") as (work, volume_offline):
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            "raft",
            target_backend,
            "encrypted-portable",
            False,
            storage_mode,
            volume_offline,
            raft_recipient=target_backend == "raft",
            protect_raft_replica=target_backend == "raft",
            evolve_index=storage_mode == "document",
            released_raft_binary=released,
            roll_order=roll_order,
        )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    not os.environ.get("ANTFLY_RELEASED_RAFT_BIN"),
    reason="set ANTFLY_RELEASED_RAFT_BIN to a released plaintext Raft CLI",
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize("backup_format", ["encrypted-portable", "native"])
def test_released_plaintext_raft_to_encrypted_quepaxa(
    monkeypatch, storage_mode, backup_format
):
    from encrypted_volumes import encrypted_image

    released = resolve_binary_path(os.environ["ANTFLY_RELEASED_RAFT_BIN"])
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    assert not os.path.samefile(released, current)
    with encrypted_image("released-raft") as work:
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            "raft",
            "quepaxa",
            backup_format,
            False,
            storage_mode,
            None,
            released_raft_binary=released,
        )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    not os.environ.get("ANTFLY_RELEASED_RAFT_BIN"),
    reason="set ANTFLY_RELEASED_RAFT_BIN to a released plaintext Raft CLI",
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize("backup_format", ["encrypted-portable", "native"])
@pytest.mark.parametrize("protection", ["primary", "transfer"])
def test_released_plaintext_raft_to_keyed_raft(
    monkeypatch, storage_mode, backup_format, protection
):
    from encrypted_volumes import encrypted_disk

    released = resolve_binary_path(os.environ["ANTFLY_RELEASED_RAFT_BIN"])
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    assert not os.path.samefile(released, current)
    with encrypted_disk("released-to-keyed-raft") as (work, volume_offline):
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            "raft",
            "raft",
            backup_format,
            False,
            storage_mode,
            volume_offline,
            raft_recipient=True,
            protect_raft_replica=protection == "transfer",
            evolve_index=storage_mode == "document",
            released_raft_binary=released,
        )


@e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
@pytest.mark.parametrize("target_backend", ["raft", "quepaxa"])
def test_released_plaintext_raft_indexed_recovery(
    monkeypatch, request, pinned_plaintext_writer, target_backend, storage_mode
):
    """Recover indexes created by the released writer before protected cutover."""
    from encrypted_volumes import encrypted_disk

    with encrypted_disk("released-indexed") as (work, volume_offline):
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            "raft",
            target_backend,
            "encrypted-portable",
            False,
            storage_mode,
            volume_offline,
            released_raft_binary=pinned_plaintext_writer,
            raft_recipient=target_backend == "raft",
            protect_raft_replica=target_backend == "raft",
            indexed_handoff=storage_mode == "document",
            rejoin_relational_index=storage_mode == "relational",
        )
    record_volume_evidence(request)


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
def test_quepaxa_to_keyed_raft_restore(monkeypatch, storage_mode):
    from encrypted_volumes import encrypted_disk

    with encrypted_disk("raft-recipient") as (work, volume_offline):
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            "quepaxa",
            "raft",
            "encrypted-portable",
            True,
            storage_mode,
            volume_offline,
            raft_recipient=True,
        )


@e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_mode", ["document", "relational"])
def test_native_to_keyed_raft_restore(monkeypatch, storage_mode):
    from encrypted_volumes import encrypted_disk

    with encrypted_disk("native-recipient") as (work, volume_offline):
        _cross_backend_table_recovery(
            work,
            monkeypatch,
            "raft",
            "raft",
            "native",
            False,
            storage_mode,
            volume_offline,
            raft_recipient=True,
        )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_quepaxa_restore_reopens_after_index_change(tmp_path, monkeypatch):
    _cross_backend_table_recovery(
        tmp_path,
        monkeypatch,
        "quepaxa",
        "quepaxa",
        "encrypted-portable",
        False,
        "document",
        None,
        evolve_index=True,
    )


def _assert_recovery_refuses_wrong_keys(cluster, *, protect_data):
    """Reject same-ID, wrong-material keys before retrying the exact cut."""
    from test_encrypted_volume_recovery import keyring

    def envelopes():
        return {path: file_sha256(path) for path in cluster.root.rglob("directory.key")}

    before = envelopes()
    assert before

    def reject(role, command, ports):
        setting = f"ANTFLY_{cluster.backend.upper()}_{role}_KEYRING"
        ring = Path(cluster.process_env[setting])
        key_id = json.loads(ring.read_text())["active"]
        wrong = keyring(cluster.root / f"wrong-recovery-{role}.json", key_id)
        result = cluster.port_reservations.handoff_to(
            ports,
            lambda: subprocess.run(
                debuggable_command(command),
                env={**cluster.process_env, setting: str(wrong)},
                cwd=REPO_ROOT,
                capture_output=True,
                timeout=15,
                check=False,
            ),
        )
        assert result.returncode > 0, (role, result.stderr)
        assert b"error.CorruptInput" in result.stderr, (role, result.stderr)
        assert envelopes() == before

    if cluster.backend == "quepaxa":
        for role in ("WAL", "METADATA"):
            reject(
                role,
                cluster._metadata_command(1, recover=True),
                cluster._metadata_listener_ports(0),
            )
    if protect_data:
        reject("DATA", cluster._data_command(0), cluster._data_listener_ports(0))
    reject("PRIMARY", cluster._data_command(0), cluster._data_listener_ports(0))
    return before


def _restore_wait_diagnostics(session, target, job_id):
    """Observe the admitted job without submitting or retrying any work."""
    fields = (
        "attempt_id",
        "phase",
        "completed_table_count",
        "published_table_count",
        "durability_pending_table_count",
        "total_table_count",
        "updated_at_ms",
    )
    observations = []
    for base in target.metadata_public_urls:
        try:
            response = session.get(f"{base}/restore/jobs/{job_id}", timeout=2)
            if not response.ok:
                observations.append({"status": response.status_code})
                continue
            job = response.json()
            if not isinstance(job, dict) or job.get("job_id") != job_id:
                observations.append({"invalid_job": True})
                continue
            observations.append({name: job.get(name) for name in fields})
        except (requests.RequestException, ValueError) as exc:
            observations.append({"probe_error": type(exc).__name__})
    return observations


def test_restore_wait_diagnostics_only_observes_the_admitted_job():
    from types import SimpleNamespace

    urls = ["http://one", "http://two", "http://three"]
    calls = []

    def get(url, *, timeout):
        calls.append((url, timeout))
        if len(calls) == 1:
            raise requests.Timeout("private transport details")
        return SimpleNamespace(
            ok=True,
            json=lambda: {
                "job_id": "another" if len(calls) == 2 else "original",
                "attempt_id": 4,
                "phase": "running",
                "error": "private job details",
                "completed_table_count": 2,
            },
        )

    observed = _restore_wait_diagnostics(
        SimpleNamespace(get=get), SimpleNamespace(metadata_public_urls=urls), "original"
    )
    assert calls == [(f"{url}/restore/jobs/original", 2) for url in urls]
    assert observed[0] == {"probe_error": "Timeout"}
    assert observed[1] == {"invalid_job": True}
    assert observed[2]["attempt_id"] == 4
    assert observed[2]["completed_table_count"] == 2
    assert "private" not in repr(observed)


def _reopen_before_volume_loss(cluster, node):
    index = node - 4
    proc = cluster.data_procs[index]
    proc.kill()
    proc.wait(timeout=10)
    cluster.restart_crashed_nodes(metadata=False, indices=[index])


def _retain_mixed_primary(cluster, source, copies, rings):
    """Keep only the stopped table and its journal on a separate encrypted disk."""
    target = cluster.root / "retained-mixed" / source.parent.name / source.name
    target.parent.mkdir(mode=0o700, parents=True)
    assert target.parent.stat().st_dev != source.stat().st_dev
    # Rebase physical names only. The expected hashes, owner, checkpoint
    # membership and committed WAL extents come from the donor before loss.
    retained = []
    for row in copies:
        if not Path(row["path"]).is_relative_to(source):
            continue
        item = row.copy()
        for field in ("path", "envelope"):
            if field in item:
                item[field] = str(target / Path(row[field]).relative_to(source))
        retained.append(item)
    assert {
        ("profiles", "leann_graph"),
        ("generated", "hbc_posting"),
        ("generated", "hbc_posting_segment"),
    } <= {(row.get("index_name"), row.get("kind")) for row in retained}
    shutil.copytree(source, target, symlinks=True)
    return target, retained, rings


def _lose_voter_volume(
    cluster,
    node,
    disk,
    stores,
    directories,
    *,
    graph=False,
    leann=False,
    generated=False,
    retain_mixed=False,
):
    """Pin the stopped disk inventory. Losing access never proves retirement."""
    home = cluster.data_volumes[node - 4]
    replica = home / f"data-{node}-replicas"
    copies = []
    profiles = {}
    for path, owner, keyring, receipt in directories:
        envelope = path / "directory.key"
        assert receipt["store_id"] == stores[owner]
        assert receipt["sha256"] == hashlib.sha256(envelope.read_bytes()).hexdigest()
        ref = str(envelope.relative_to(replica))
        profiles[ref] = {"keyring": str(keyring)}
        copies.append(
            {
                "ref": ref,
                "format": "directory_key",
                "path": str(envelope),
                "owner": owner,
                "sha256": receipt["sha256"],
                "recovery_profile": ref,
            }
        )
    assert len(copies) == len(profiles) == len(stores)
    assert {entry["owner"] for entry in copies} == set(stores)
    key_ids = {
        json.loads(Path(item["keyring"]).read_bytes())["active"]
        for item in profiles.values()
    }
    inventory = cluster.root / "lost-inventory.json"
    rings = cluster.root / "lost-profiles.json"
    rings.write_text(json.dumps(profiles))
    primaries = {
        Path(row["path"]).parent: row
        for row in copies
        if Path(row["path"]).parent.name == "table-db"
    }
    before = directory_envelope_members(replica, track_payloads=True)
    indexes = ReplicaIndexes(Path(cluster.cli_binary), rings)
    for envelope in list(copies):
        copies.extend(standalone_control_inventory(envelope))
    indexes.extend(copies, before[2], primaries)
    indexes.finish()
    if graph:
        _assert_graph_and_text_inventory(copies)
    if leann:
        verify_leann_inventory(
            primaries,
            copies,
            "profiles",
            replicated=cluster.backend == "quepaxa",
            binary=cluster.cli_binary,
            keyring_profiles=profiles,
        )
    if generated:
        verify_vector_inventory(primaries, copies)
    assert directory_envelope_members(replica, track_payloads=True) == before
    inventory.write_text(json.dumps({"version": 1, "copies": copies}))

    coverage, verified = _audit_stopped_volume(
        cluster, replica, inventory, rings, key_ids, copies, lost=False
    )
    _assert_replica_wal_controls(copies, verified)
    _assert_independent_journals(
        copies, {row["ref"]: row for row in verified["copies"]}
    )
    assert coverage["envelope_count"] == len(stores)
    retained = None
    if retain_mixed:
        (source,) = primaries
        retained = _retain_mixed_primary(cluster, source, copies, rings)
    disk.close()
    assert not home.exists()
    coverage, lost = _audit_stopped_volume(
        cluster, replica, inventory, rings, key_ids, copies, lost=True
    )
    assert coverage["reason"] == "invalid_directory_envelope_layout"
    scope = _stopped_volume_scope("lost", replica, inventory, lost, key_ids)
    return (lost["started_at"], scope), retained


def _audit_stopped_volume(cluster, replica, inventory, rings, key_ids, copies, *, lost):
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            REPO_ROOT.parent / "scripts/verify_retained_backup_keys.py",
            inventory,
            "--antfly",
            cluster.cli_binary,
            "--keyring-profiles",
            rings,
            "--require-key-descriptors",
            *(arg for key in sorted(key_ids) for arg in ("--retiring-key", key)),
            "--directory-envelope-root",
            replica,
        ],
        capture_output=True,
        timeout=60,
    )
    assert result.returncode == (2 if lost else 1), (
        result.stderr,
        result.stdout[:1024],
    )
    report = json.loads(result.stdout)
    assert report["status"] == ("unverified" if lost else "retirement_dependency")
    assert {row["ref"]: row["status"] for row in report["copies"]} == dict.fromkeys(
        (item["ref"] for item in copies), "unverified" if lost else "requires_key"
    )
    (coverage,) = report["directory_envelope_coverage"]
    assert coverage["path"] == str(replica)
    assert coverage["status"] == ("unverified" if lost else "verified")
    return coverage, report


def _stopped_volume_scope(name, replica, inventory, report, key_ids):
    audit_file = inventory.parent / f"{name}-voter-audit.json"
    audit_file.write_text(json.dumps(report))
    return dict(
        id=name,
        audit="retained-backup-keys",
        key_dependency_version=1,
        scope=dict(repository_roots=[], directory_envelope_roots=[str(replica)]),
        inventory=inventory.name,
        inventory_sha256=file_sha256(inventory).hex(),
        report=audit_file.name,
        report_sha256=file_sha256(audit_file).hex(),
        retiring_keys=sorted(key_ids),
        retiring_archive_ciphers=[],
    )


class _IndexedHandoff:
    """Three source ranges with independently observable graph and vector state."""

    def __init__(self, session, table, documents, *, released_writer=None):
        self.released_writer = released_writer
        self.session = session
        self.table = table
        self.documents = documents
        self.keys = tuple(documents)
        self.field, self.explicit, self.destination = self.keys
        documents[self.field]["parent_id"] = self.destination
        self.original = GraphEdge(self.explicit, self.destination)
        self.redirected = GraphEdge(self.explicit, "new", (self.destination,))
        # Every range owns outgoing adjacency, even when the other two move.
        self.stable = GraphEdge(self.destination, self.field)
        # Orthogonal prefixes make rankings deterministic. Random tails let
        # the stopped-store scan recognize the original float payloads.
        self.vectors = [
            [float(i == j) for j in range(3)]
            + [(1 + secrets.randbelow(255)) / 4096 for _ in range(13)]
            for i in range(3)
        ]
        self.markers = _retained_row_markers(dict(enumerate(self.keys)))
        self.markers.extend(struct.pack("<16f", *v) for v in self.vectors)
        self.after_loss = None

    def _embeddings(self, i, moved):
        slot = 1 - i if moved and i < 2 else i
        term = 44 if moved and i == 0 else 11 * (i + 1)
        return {"_embeddings": {"dense": self.vectors[slot], "terms": {str(term): 1.0}}}

    def seed(self):
        return {
            key: self.documents[key] | self._embeddings(i, False)
            for i, key in enumerate(self.keys)
        }

    def backfill(self, cluster, groups):
        _create_external_index(
            cluster,
            self.session,
            self.table,
            "dense",
            {"dimension": len(self.vectors[0])},
        )
        _create_external_index(
            cluster, self.session, self.table, "terms", {"sparse": True}
        )
        _create_graph_index(
            self.session, cluster.data_api_urls[0], self.table, with_field=True
        )
        self.write(cluster, groups, self.original)

    def after_disk_loss(self, newer):
        # Preserve the pre-loss row's field and embeddings. Only the quorum
        # receives the new edge and its independently searchable vector.
        self.after_loss = GraphEdge("8:added", "z:added")
        vector = [-v for v in self.vectors[0]]
        self.markers.append(struct.pack("<16f", *vector))
        newer[self.field]["parent_id"] = self.destination
        updates = newer.copy()
        updates[self.field] = newer[self.field] | self._embeddings(0, False)
        source = self.after_loss.source
        updates[source] = (
            newer[source]
            | self.after_loss.documents()[source]
            | {"_embeddings": {"dense": vector, "terms": {"55": 1.0}}}
        )
        return updates

    def audit(self, cluster, groups, nodes):
        ring = Path(
            cluster.process_env[f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"]
        )
        for node in nodes:
            root = cluster.data_volumes[node - 4] / f"data-{node}-replicas"
            identity = (root / "root_identity.checkpoint").read_bytes()
            for group in groups:
                primary, owner = _table_directory_stores(
                    root, group, identity, cluster.backend
                )[0]
                verify_graph_files(cluster.cli_binary, primary, owner, ring)
                _verify_vector_files(cluster.cli_binary, primary, owner, ring)

    def check(self, cluster, groups, edge):
        moved = bool(edge.previous)
        ordered = (self.explicit, self.field, self.destination) if moved else self.keys
        probes = [
            ("dense", vector, key)
            for vector, key in zip(self.vectors, ordered, strict=True)
        ]
        terms = {
            11: None if moved else self.field,
            22: self.explicit,
            33: self.destination,
            44: self.field if moved else None,
        }
        graphs = [
            (self.stable, "cites"),
            (edge, "cites"),
            (GraphEdge(self.field, edge.target, edge.previous), "parent"),
        ]
        if self.after_loss:
            probes.append(
                ("dense", [-v for v in self.vectors[0]], self.after_loss.source)
            )
            terms[55] = self.after_loss.source
            graphs.append((self.after_loss, "cites"))
        for term, hit in terms.items():
            probes.append(("terms", {"indices": [term], "values": [1.0]}, hit))
        _check_vector_probes(cluster, self.session, self.table, probes)
        _wait_vector_files(cluster, groups, released_writer=self.released_writer)
        for probe, kind in graphs:
            _check_graph_edge(
                self.session,
                cluster,
                cluster.data_api_urls,
                self.table,
                probe,
                edge_type=kind,
            )

    def write(self, cluster, groups, edge):
        self.documents[self.field]["parent_id"] = edge.target
        inserts = {
            self.explicit: self.documents[self.explicit]
            | edge.documents()[self.explicit]
        }
        if edge.previous:
            inserts[self.field] = self.documents[self.field]
        else:
            inserts[self.destination] = (
                self.documents[self.destination]
                | self.stable.documents()[self.destination]
            )
        for i, key in enumerate(self.keys):
            if key in inserts:
                inserts[key] = inserts[key] | self._embeddings(i, bool(edge.previous))
        result = _batch_cluster_docs_when_writable(
            cluster, self.session, self.table, inserts=inserts, sync_level="full_index"
        )
        assert result is not None and result["inserted"] == len(inserts)
        self.check(cluster, groups, edge)


def _interrupt_native_migration(
    target, session, table, documents, read_job, terminal, _owner
):
    """Lose the data quorum after the hidden decoder has started writing."""
    roots = [
        target.data_volumes[node - 4] / f"data-{node}-replicas"
        for node in target.data_node_ids
    ]

    def staged():
        return next(
            (
                source.name.split("restore-source-", 1)[1][:64]
                for root in roots
                for source in root.glob("group-*/table-db.restore-source-*")
                if source.is_dir()
                for body in source.glob("**/.restore-primary-spool/*/body.enc")
                if body.is_file()
            ),
            None,
        )

    staged_scope = wait_until(staged, timeout_s=60, interval_s=0.005)
    if staged_scope is None:
        observed = read_job() or {}
        pytest.fail(
            "no protected staging observed, phase=%s error=%s published=%s"
            % tuple(
                observed.get(key) for key in ("phase", "error", "published_table_count")
            )
        )
    for proc in target.data_procs[:2]:
        proc.kill()
    for proc in target.data_procs[:2]:
        proc.wait(timeout=10)
    job = wait_until(read_job, timeout_s=15)
    assert job and job["phase"] not in terminal, job and job["phase"]
    assert job.get("published_table_count", 0) == 0
    response = session.get(f"{target.data_api_urls[2]}/tables/{table}", timeout=10)
    assert response.status_code == 404, response.status_code
    target.data_procs[2].kill()
    target.data_procs[2].wait(timeout=10)

    markers = [
        marker for row in documents.values() for marker in _retained_row_markers(row)
    ]
    enrolled = set()
    for node, root in zip(target.data_node_ids, roots, strict=True):
        before = directory_envelope_members(root, track_payloads=True)
        envelopes, required, _, _ = before
        assert required <= envelopes, required - envelopes
        identity = (root / "root_identity.checkpoint").read_bytes()
        ring = Path(
            target.process_env[f"ANTFLY_{target.backend.upper()}_PRIMARY_KEYRING"]
        )

        def primary_owner(group):
            number = int(group.name.removeprefix("group-"))
            return _table_directory_stores(root, number, identity, target.backend)[0][1]

        decoders = set()
        for group, scope, key in restore_primary_envelopes(before[2]):
            owner = restore_decoder_owner(scope, primary_owner(group))
            _verify_directory_key(
                target.cli_binary, key.parent, owner, ring, "migration"
            )
            decoders.add(key)
            enrolled.add(scope)
        assert set(restore_source_envelopes(None, before[2])) <= decoders
        for primary, scopes in restore_spool_inventory(before[2]).items():
            for scope, key in scopes.items():
                receipt = json.loads(
                    subprocess.check_output(
                        [
                            target.cli_binary,
                            "storage",
                            "verify-restore-spool-key",
                            key,
                            primary_owner(primary.parent),
                            scope,
                            ring,
                        ],
                        timeout=10,
                    )
                )
                assert receipt["format"] == "restore_spool_key"
                assert receipt["wrapping_key_id"] == "migration"
                assert receipt["sha256"] == file_sha256(key).hex()
        assert_voter_no_cleartext(root.parent, node, markers)
        assert directory_envelope_members(root, track_payloads=True) == before
    assert staged_scope in enrolled
    target.restart_crashed_nodes(metadata=False, indices=range(3))


def _rejoin_migrated_relational_index(
    target, session, table, version, topology, documents, later_document, markers
):
    """Require a stale encrypted replica to catch up with two indexed mutations."""
    assert len(target.data_procs) == len(topology[1]) == len(documents) == 3
    changed, deleted, _ = sorted(documents)
    successor = deleted + ":successor"
    expected = {**documents, "new": later_document}
    retired = []

    def stop(index):
        process = target.data_procs[index]
        process.kill()
        process.wait(timeout=10)

        if target.data_backend == "raft":
            # Local index visibility can predate a new election. Require
            # both survivors to serve a fresh read in every range before
            # submitting a transaction against the changed majority.
            target.assert_processes_alive(offline_data=(index,))
            catalog = target.wait_for_metadata_work_owner()
            for group in sorted(topology[1]):
                target.wait_for_group_leader(group, catalog=catalog, excluded=index)
            _assert_group_local_rows(
                target,
                topology,
                expected,
                voters=tuple(v for v in range(3) if v != index),
                consistency="read_index",
            )

    def check(voters):
        # The successor is in the deleted row's range. Verify it locally
        # before treating a missing document as a successful deletion.
        _assert_group_local_rows(
            target, topology, expected | {deleted: None}, voters=voters
        )
        lookup = partial(
            _assert_indexed_relational_rows,
            target,
            session,
            table,
            version,
            fields=("body",),
            voters=voters,
        )
        # Cover both migrated and post-cutover keys, including duplicates.
        lookup(expected, bounds=("a", "z"))
        for body in retired:
            lookup({}, bounds=(body, body))

    stop(2)
    updates = {
        key: {"body": "rejoined" + secrets.token_hex(24)}
        for key in (changed, successor)
    }
    _batch_cluster_docs_when_writable(
        target,
        session,
        table,
        inserts=updates,
        deletes=(deleted,),
        offline_data=(2,),
        timeout_s=60,
    )
    retired.extend([expected[changed]["body"], expected.pop(deleted)["body"]])
    expected.update(updates)
    check((0, 1))
    target.restart_crashed_node(metadata=False, index=2)
    check((2,))

    # Require the rejoined voter for a new commit and retire the successor's
    # first index value before reopening all three encrypted directories.
    stop(0)
    replacement = {"body": "replacement" + secrets.token_hex(24)}
    _batch_cluster_docs_when_writable(
        target,
        session,
        table,
        inserts={successor: replacement},
        api_url=target.data_api_urls[2],
        offline_data=(0,),
        timeout_s=60,
    )
    retired.append(expected[successor]["body"])
    expected[successor] = replacement
    check((1, 2))

    def audit():
        for row in (*updates.values(), replacement):
            markers.extend(_retained_row_markers(row))
        for node in target.data_node_ids:
            assert_voter_no_cleartext(target.root, node, markers)

    target.restart_cold_majority(
        metadata=False, voters=(0, 1, 2), inspect_stopped=audit
    )
    check((0, 1, 2))


def _cross_backend_table_recovery(
    work,
    monkeypatch,
    source_backend,
    target_backend,
    backup_format,
    source_encrypted,
    storage_mode,
    volume_offline,
    *,
    indexed_handoff=False,
    rejoin_relational_index=False,
    raft_recipient=False,
    protect_raft_replica=False,
    evolve_index=False,
    released_raft_binary=None,
    roll_order=None,
    lose_source_volume=False,
):
    from test_encrypted_volume_recovery import keyring, recovery_cli

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    snapshot_scope = "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"
    keyrings = (
        "ANTFLY_QUEPAXA_WAL_KEYRING",
        "ANTFLY_QUEPAXA_METADATA_KEYRING",
        "ANTFLY_QUEPAXA_DATA_KEYRING",
        "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING",
        "ANTFLY_QUEPAXA_PRIMARY_KEYRING",
    )
    # Never inherit a wrapping key from the invoking developer or CI job.
    for setting in (
        "ANTFLY_RAFT_PRIMARY_KEYRING",
        "ANTFLY_RAFT_WAL_KEYRING",
        "ANTFLY_RAFT_DATA_KEYRING",
        "ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING",
        "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE",
    ):
        monkeypatch.delenv(setting, raising=False)
    monkeypatch.setenv("TMPDIR", str(work))
    for setting in (*keyrings, snapshot_scope):
        monkeypatch.delenv(setting, raising=False)

    def configure_quepaxa():
        for setting in keyrings:
            path = keyring(work / f"{setting}.json", "migration")
            monkeypatch.setenv(setting, str(path))
        monkeypatch.setenv(snapshot_scope, secrets.token_hex(16))

    table = "migration_fixture"
    encrypted_export = backup_format == "encrypted-portable"
    plaintext_migration = (
        source_backend == target_backend == "quepaxa"
        or released_raft_binary is not None
    ) and not source_encrypted
    shard_count = 3 if encrypted_export else 1
    keys = ("0:first", "8:middle", "z:last") if encrypted_export else ("retained",)
    if rejoin_relational_index:
        assert (
            encrypted_export and storage_mode == "relational" and released_raft_binary
        )
    if indexed_handoff:
        assert encrypted_export and storage_mode == "document" and not roll_order
        keys = tuple(f"{prefix}:{secrets.token_hex(24)}" for prefix in "08z")
    documents = {
        key: {"body": "beforemigration" + secrets.token_hex(24)} for key in keys
    }
    later_document = {"body": "aftermigration" + secrets.token_hex(24)}
    backup_dir = work / "repository"
    backup_dir.mkdir()
    repository = {
        "backup_id": f"{source_backend}-{backup_format}",
        "location": _file_location(backup_dir),
        "connection": BACKUP_CONNECTION,
    }
    definition = {"num_shards": shard_count}
    archive = work / "retained.afe"
    recovery = work / "archive-recovery.json"

    run_cli = recovery_cli(binary)

    def cli(*args, check=True):
        return run_cli(work, *args, check=check, timeout=210)

    if storage_mode == "relational":
        definition["schema"] = _indexed_body_schema()

    with requests.Session() as session:
        indexes = (
            _IndexedHandoff(
                session, table, documents, released_writer=released_raft_binary
            )
            if indexed_handoff
            else None
        )
        encrypted_raft_source = source_backend == "raft" and source_encrypted
        encrypted_handoff = source_encrypted and (
            encrypted_raft_source or protect_raft_replica
        )
        if source_encrypted and source_backend == "quepaxa":
            configure_quepaxa()
        with ExitStack() as sources:
            rejected_rows = {}
            lost_stores = {}
            surviving_nodes = None
            data_volumes = None
            if lose_source_volume:
                from encrypted_volumes import encrypted_image

                assert source_encrypted and encrypted_export and not roll_order
                disk = sources.enter_context(ExitStack())
                separate = disk.enter_context(encrypted_image("lost-data-voter"))
                assert (
                    separate.is_mount() and separate.stat().st_dev != work.stat().st_dev
                )
                data_volumes = (None, None, separate)
            if roll_order:
                assert source_backend == "raft" and released_raft_binary is not None
                source, documents, rejected_rows = sources.enter_context(
                    _rolled_plaintext_raft(
                        work,
                        released_raft_binary,
                        binary,
                        table,
                        storage_mode,
                        roll_order,
                        shard_count,
                    )
                )
            else:
                source = ThreeByThreeBackupCluster(
                    released_raft_binary or binary,
                    backend=source_backend,
                    data_volumes=data_volumes,
                    root_parent=work,
                    protect_primary=encrypted_raft_source,
                    protect_raft_transfer=encrypted_raft_source,
                    protect_raft_wal=encrypted_raft_source,
                )
                sources.callback(source.stop)
                assert source.root.stat().st_dev == work.stat().st_dev
                _create_cluster_table_when_admitted(source, session, table, definition)
                source_topology = wait_until(
                    lambda: source.fully_replicated_topology(
                        table, shard_count=shard_count
                    ),
                    timeout_s=90,
                )
                assert source_topology, source.debug_logs()
                _seed_cluster_docs_when_writable(
                    source, session, table, indexes.seed() if indexes else documents
                )
                if indexes:
                    indexes.backfill(source, source_topology[1])
            if lose_source_volume:
                _assert_group_local_rows(source, source_topology, documents)
                if source_backend == "quepaxa":
                    # The first backup may require an all-voter decoder
                    # barrier. Activate it before losing a member, then remove
                    # that export so only a new quorum cut can recover.
                    with tempfile.TemporaryDirectory(dir=work) as warm:
                        warm_root = Path(warm)
                        repo = warm_root / "repo"
                        repo.mkdir()
                        cli(
                            "backup",
                            "--table",
                            table,
                            "--connection",
                            BACKUP_CONNECTION,
                            "--url",
                            source.data_urls[0],
                            "--backup-id",
                            "activate-backup",
                            "--location",
                            _file_location(repo),
                            "--out",
                            warm_root / "initial.afe",
                            "--keyring",
                            keyring(warm_root / "activation.json", "activation"),
                            "--cipher",
                            "aes256-gcm",
                        )
                surviving_nodes = source.data_node_ids[:2]
                if indexes:
                    _reopen_before_volume_loss(source, source.data_node_ids[2])
                    _assert_group_local_rows(source, source_topology, documents)
                lost = source.data_procs[2]
                lost.kill()
                lost.wait(timeout=10)
                directories = []
                lost_markers = [row["body"].encode() for row in documents.values()]
                if indexes:
                    lost_markers.extend(indexes.markers)
                    indexes.audit(source, source_topology[1], source.data_node_ids[2:])
                lost_stores = _assert_table_protection(
                    source,
                    source_topology[1],
                    lost_markers,
                    selected_nodes=source.data_node_ids[2:],
                    inventory=directories,
                )
                _lose_voter_volume(
                    source, source.data_node_ids[2], disk, lost_stores, directories
                )
                # The replacement archive must contain writes that could
                # never have reached the lost volume.
                newer = {
                    key: {"body": "afterloss" + secrets.token_hex(24)}
                    for key in (keys[0], "8:added", "z:added")
                }
                updates = indexes.after_disk_loss(newer) if indexes else newer
                _batch_cluster_docs_when_writable(
                    source,
                    session,
                    table,
                    inserts=updates,
                    offline_data=(2,),
                    timeout_s=60,
                )
                documents.update(newer)
                _assert_group_local_rows(
                    source, source_topology, documents, voters=(0, 1)
                )
            source_primaries = list(source.root.rglob("table-db"))
            assert (
                len(source_primaries) == (2 if lose_source_volume else 3) * shard_count
            ), source.debug_logs()
            assert all(
                (path / "directory.key").is_file() == source_encrypted
                for path in source_primaries
            )
            if plaintext_migration:
                markers = [row["body"].encode() for row in documents.values()]
                assert any(
                    contains_marker(path, markers)
                    for root in source_primaries
                    for path in root.rglob("*")
                    if path.is_file()
                )
            if encrypted_export:
                writer = work / "archive-writer.json"
                keyring(writer, "writer")
                keyring(recovery, "recovery")
                original = work / "source.afe"
                cli(
                    "backup",
                    "--table",
                    table,
                    "--connection",
                    BACKUP_CONNECTION,
                    "--url",
                    (
                        source.data_urls[0]
                        if source_backend == "quepaxa"
                        else source.metadata_admin_urls[
                            source.metadata_stable_leader_id(timeout_s=30) - 1
                        ]
                    ),
                    "--backup-id",
                    repository["backup_id"],
                    "--location",
                    repository["location"],
                    "--out",
                    original,
                    "--keyring",
                    writer,
                    "--cipher",
                    "aes256-gcm",
                )
                cli(
                    "backup",
                    "rewrap",
                    "--input",
                    original,
                    "--out",
                    archive,
                    "--keyring",
                    writer,
                    "--new-keyring",
                    recovery,
                )
                original.unlink()
                writer.unlink()
                if plaintext_migration and indexes:
                    assert not contains_marker(archive, markers + indexes.markers)
                if encrypted_handoff:
                    # Check a stable source cut before discarding its keys.
                    markers = [row["body"].encode() for row in documents.values()]
                    markers += [base64.b64encode(value) for value in markers]
                    for proc in source.data_procs:
                        if proc.poll() is None:
                            proc.kill()
                    for proc in source.data_procs:
                        proc.wait(timeout=10)
                    if indexes:
                        markers.extend(indexes.markers)
                        indexes.audit(
                            source,
                            source_topology[1],
                            surviving_nodes or source.data_node_ids,
                        )
                    source_stores = _assert_table_protection(
                        source,
                        source_topology[1],
                        markers,
                        selected_nodes=surviving_nodes,
                    )
                    assert source_stores.keys().isdisjoint(lost_stores)
                    assert set(source_stores.values()).isdisjoint(lost_stores.values())
                    source_stores.update(lost_stores)
                    assert len(source_stores) == 3 * (2 + 4 * shard_count)
                    assert not contains_marker(archive, markers)
            else:
                backup = _check_response(
                    session.post(
                        f"{source.backup_url(timeout_s=30)}/backup",
                        json={
                            **repository,
                            "table_names": [table],
                            "format": backup_format,
                        },
                        timeout=60,
                    )
                )
                assert backup["status"] == "completed", backup
        assert not source.root.exists()

        if target_backend == "quepaxa":
            configure_quepaxa()
        else:
            for setting in keyrings:
                if setting in os.environ:
                    Path(os.environ[setting]).unlink()
                    monkeypatch.delenv(setting)
            monkeypatch.delenv(snapshot_scope, raising=False)
            if raft_recipient:
                target_primary_keyring = keyring(
                    work / "raft-primary.json", "migration"
                )
                monkeypatch.setenv(
                    "ANTFLY_RAFT_PRIMARY_KEYRING", str(target_primary_keyring)
                )
        target = ThreeByThreeBackupCluster(
            binary,
            backend=target_backend,
            root_parent=work,
            protect_primary=raft_recipient,
            protect_raft_transfer=protect_raft_replica,
            protect_raft_wal=protect_raft_replica,
        )
        try:
            assert target.root.stat().st_dev == work.stat().st_dev
            if encrypted_export:
                shutil.rmtree(backup_dir)
                backup_dir.mkdir()
                verified = json.loads(
                    cli(
                        "backup", "verify", "--input", archive, "--keyring", recovery
                    ).stdout
                )
                assert verified["cipher"] == "aes256-gcm", verified
                assert verified["wrapping_key_id"] == "recovery", verified
                staging = work / "unavailable-staging"
                staging.write_bytes(b"reserved")

                def restore_owner():
                    for index, base in enumerate(target.metadata_public_urls):
                        # A cold follower can stall during leader election.
                        # Only retry discovery, never the restore submission.
                        try:
                            response = session.get(f"{base}/restore/jobs", timeout=3)
                        except (requests.ConnectionError, requests.Timeout):
                            continue
                        if _is_metadata_not_leader_response(response):
                            continue
                        response.raise_for_status()
                        return target.metadata_admin_urls[index]
                    return None

                owner = wait_until(restore_owner, timeout_s=30)
                assert owner is not None, target.debug_logs()
                restore = (
                    "restore",
                    "--input",
                    archive,
                    "--staging-dir",
                    staging,
                    "--table",
                    table,
                    "--connection",
                    BACKUP_CONNECTION,
                    "--location",
                    repository["location"],
                    "--url",
                    owner,
                    "--idempotency-key",
                    "recover-encrypted-portable",
                )
                wrong = work / "wrong.json"
                keyring(wrong, "recovery")
                refused = cli(*restore, "--keyring", wrong, check=False)
                assert refused.returncode != 0, refused.stdout
                assert not list(backup_dir.iterdir())
                assert not target.refresh_table_identity(table)
                admitted = json.loads(
                    cli("--output", "json", *restore, "--keyring", recovery).stdout
                )
                restored = cli(
                    "--output",
                    "json",
                    "restore",
                    "--job-id",
                    admitted["job_id"],
                    "--url",
                    owner,
                    "--wait-timeout",
                    "180",
                    check=False,
                )
                if restored.returncode != 0:
                    observations = _restore_wait_diagnostics(
                        session, target, admitted["job_id"]
                    )
                    pytest.fail(
                        f"restore job {admitted['job_id']} wait failed "
                        f"with exit {restored.returncode}, metadata={observations}\n"
                        f"{restored.stderr.decode(errors='replace')}\n"
                        f"{target.debug_logs()}"
                    )
                terminal = json.loads(restored.stdout)
                assert terminal["job_id"] == admitted["job_id"], terminal
                assert terminal["phase"] == "succeeded", terminal
                assert terminal["published_table_count"] == 1, terminal
                assert terminal["completed_table_count"] == 1, terminal
                assert terminal["durability_pending_table_count"] == 0, terminal
                assert staging.read_bytes() == b"reserved"
                archive.unlink()
                recovery.unlink()
            else:
                if released_raft_binary is not None and target_backend == "quepaxa":
                    target._enroll_store_roots()
                completed = _restore_fresh_tables(
                    target,
                    session,
                    repository,
                    request_key=f"migrate-{backup_format}",
                    before_wait=(
                        partial(
                            _interrupt_native_migration,
                            target,
                            session,
                            table,
                            documents,
                        )
                        if released_raft_binary is not None
                        and (target_backend == "quepaxa" or protect_raft_replica)
                        and backup_format == "native"
                        else None
                    ),
                )
                assert completed["result"]["committed_table_count"] == 1, completed
            assert wait_until(
                lambda: target.refresh_table_identity(table), timeout_s=30
            ), target.debug_logs()
            topology = wait_until(
                lambda: target.fully_replicated_topology(
                    table, shard_count=shard_count
                ),
                timeout_s=90,
            )
            assert topology is not None, target.debug_logs()
            if storage_mode == "relational":
                schema_version = _check_response(
                    session.get(f"{target.data_api_urls[0]}/tables/{table}", timeout=10)
                )["schema"]["version"]
            _batch_cluster_docs_when_writable(
                target, session, table, inserts={"new": later_document}
            )

            if indexes:
                indexes.check(target, topology[1], indexes.original)
                indexes.write(target, topology[1], indexes.redirected)
            post_restore_index = None
            if evolve_index:
                post_restore_index = "after_restore"
                assert_created_index(
                    _check_response(
                        session.post(
                            f"{target.data_api_urls[0]}/tables/{table}/indexes/{post_restore_index}",
                            json={"name": post_restore_index, "type": "full_text"},
                            timeout=30,
                        )
                    ),
                    post_restore_index,
                    "full_text",
                )

            def text_index_contains(base, key, body, index=None):
                payload = {
                    "full_text_search": {"match": {"field": "body", "text": body}},
                    "limit": 1,
                }
                if index is not None:
                    payload["full_text_index"] = index
                try:
                    response = session.post(
                        f"{base}/tables/{table}/query", json=payload, timeout=3
                    )
                except (requests.ConnectionError, requests.Timeout):
                    return False
                if response.status_code in (404, 409, 503):
                    return False
                return any(
                    hit["_id"] == key
                    for result in _check_response(response)["responses"]
                    if index is None or index in result.get("resolved_indexes", ())
                    for hit in result.get("hits", {}).get("hits", [])
                )

            if post_restore_index is not None:
                assert wait_until(
                    lambda: text_index_contains(
                        target.data_api_urls[0],
                        "new",
                        later_document["body"],
                        post_restore_index,
                    ),
                    timeout_s=60,
                ), target.debug_logs()

            stopping = target.data_procs.copy()
            if volume_offline is not None or plaintext_migration:
                stopping.extend(target.metadata_procs)
            for proc in stopping:
                proc.kill()
            for proc in stopping:
                proc.wait(timeout=10)
            if encrypted_export:
                shutil.rmtree(backup_dir)
            values = [
                row["body"].encode()
                for row in (
                    *documents.values(),
                    *rejected_rows.values(),
                    later_document,
                )
            ]
            markers = values + [base64.b64encode(value) for value in values]
            if indexes:
                markers.extend(indexes.markers)
                indexes.audit(target, topology[1], target.data_node_ids)
            if target_backend == "quepaxa":
                # Verify consensus WAL and apply keys as well as the table
                # stores before trusting the recovered cluster.
                stores = _assert_quepaxa_table_protection(target, topology[1], markers)
                assert len(stores) == 3 * (2 + 4 * shard_count)
            store_ids = set()
            for node in range(4, 7):
                replica = target.root / f"data-{node}-replicas"
                if raft_recipient:
                    identity = (replica / "root_identity.checkpoint").read_bytes()
                    assert identity.startswith(b"AFROOTI1") and len(identity) == 32
                    receipt = _verify_directory_key(
                        binary,
                        *_session_directory(replica, identity),
                        target_primary_keyring,
                        "migration",
                    )
                    store_ids.add(receipt["store_id"])
                if protect_raft_replica:
                    for role, directories in (
                        (
                            "DATA",
                            _data_apply_directories(replica, topology[1], identity),
                        ),
                        (
                            "WAL",
                            _raft_wal_directories(replica, node, topology[1], identity),
                        ),
                    ):
                        ring = target.process_env[f"ANTFLY_RAFT_{role}_KEYRING"]
                        for path, owner in directories:
                            receipt = _verify_directory_key(
                                binary, path, owner, ring, "test"
                            )
                            store_ids.add(receipt["store_id"])
                    # Also scan sibling payloads and snapshot staging. A valid
                    # envelope alone does not prove that a write used the WAL.
                    assert_voter_no_cleartext(target.root, node, markers)
                for group in topology[1]:
                    primary = replica / f"group-{group}" / "table-db"
                    if target_backend == "raft":
                        assert work.is_mount()
                        assert primary.stat().st_dev == work.stat().st_dev
                    if raft_recipient or target_backend == "quepaxa":
                        assert list((primary / "wal").glob("*.log")), primary
                    if raft_recipient:
                        for store, owner in _table_directory_stores(
                            replica, group, identity, target_backend
                        ):
                            receipt = _verify_directory_key(
                                binary,
                                store,
                                owner,
                                target_primary_keyring,
                                "migration",
                            )
                            store_ids.add(receipt["store_id"])
                        if not protect_raft_replica:
                            _assert_markers_absent(primary, markers)
            if raft_recipient:
                expected = 3 + 2 * 3 * shard_count
                if protect_raft_replica:
                    expected += 3 * (1 + 2 * shard_count)
                assert len(store_ids) == expected

            if volume_offline is not None:
                target.remount_stopped_volume(volume_offline)

            if encrypted_handoff:
                target_ids = store_ids if raft_recipient else set(stores.values())
                assert target_ids.isdisjoint(source_stores.values())
            recovery_envelopes = {}
            if released_raft_binary is not None or encrypted_handoff:
                recovery_envelopes = _assert_recovery_refuses_wrong_keys(
                    target,
                    protect_data=target_backend == "quepaxa" or protect_raft_replica,
                )

            if plaintext_migration or encrypted_handoff:
                target.restart_crashed_nodes(metadata=True, indices=range(3))
                target.restart_crashed_nodes(metadata=False, indices=range(3))
            else:
                if volume_offline is not None:
                    for index in range(3):
                        target.restart_crashed_node(metadata=True, index=index)
                for index in range(3):
                    target.restart_crashed_node(metadata=False, index=index)
            assert (
                wait_until(
                    lambda: target.fully_replicated_topology(
                        table, shard_count=shard_count
                    ),
                    timeout_s=90,
                )
                == topology
            ), target.debug_logs()

            if indexes:
                indexes.check(target, topology[1], indexes.redirected)
            if plaintext_migration or encrypted_handoff:
                _assert_group_local_rows(
                    target,
                    topology,
                    {
                        **documents,
                        **dict.fromkeys(rejected_rows),
                        "new": later_document,
                    },
                )
            if post_restore_index is not None:
                for base in target.data_api_urls:
                    detail = _check_response(
                        session.get(
                            f"{base}/tables/{table}/indexes/{post_restore_index}",
                            timeout=10,
                        )
                    )
                    assert_created_index(
                        detail["config"], post_restore_index, "full_text"
                    )

            def read_row(base, key, body):
                if storage_mode == "document":
                    row = _lookup_doc_from_url(session, base, table, key)
                    if not encrypted_export or row is None:
                        return row
                    return (
                        row
                        if text_index_contains(base, key, body, post_restore_index)
                        else None
                    )
                try:
                    response = session.post(
                        f"{base}/tables/{table}/rows/query",
                        json={
                            "schema_version": schema_version,
                            "index": "by_body",
                            "fields": ["body"],
                            "limit": 1,
                            "lower": {"values": [body]},
                            "upper": {"values": [body]},
                        },
                        timeout=3,
                    )
                except (requests.ConnectionError, requests.Timeout):
                    return None
                if response.status_code in (404, 409, 503):
                    return None
                response.raise_for_status()
                return next(
                    (
                        row["row"]
                        for line in response.text.splitlines()
                        if (row := json.loads(line))["_id"] == key
                    ),
                    None,
                )

            for base in target.data_api_urls:
                for key, expected in (*documents.items(), ("new", later_document)):
                    assert (
                        wait_until(
                            lambda: read_row(base, key, expected["body"]),
                            ready_when=lambda row: row == expected,
                            timeout_s=30,
                        )
                        == expected
                    ), target.debug_logs()
            # The correct keys must reopen the same encrypted generations.
            # Allow new artifacts created by index repair during recovery.
            for path, digest in recovery_envelopes.items():
                assert file_sha256(path) == digest, path
            if rejoin_relational_index:
                _rejoin_migrated_relational_index(
                    target,
                    session,
                    table,
                    schema_version,
                    topology,
                    documents,
                    later_document,
                    markers,
                )
        except requests.RequestException as exc:
            exc.add_note(target.debug_logs())
            raise
        finally:
            target.stop()


@contextmanager
def _reject_second_upload_part(endpoint):
    """Forward signed loopback S3 requests and reject part two before MinIO sees it."""
    upstream = urlsplit(endpoint)
    assert upstream.scheme == "http" and upstream.hostname == "127.0.0.1"
    events = []

    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def forward(self):
            params = parse_qs(urlsplit(self.path).query)
            part = params.get("partNumber", [None])[0]
            size = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(size) if size else None
            if self.command == "PUT" and part == "2":
                payload = b"<Error><Code>InvalidPart</Code><Message>Test rejection</Message></Error>"
                self.send_response_only(400)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                events.append(("part", "2", 400))
                self.wfile.write(payload)
                return

            connection = HTTPConnection(upstream.hostname, upstream.port, timeout=60)
            try:
                # Preserve Host and the request target covered by the S3 signature.
                connection.request(self.command, self.path, body, dict(self.headers))
                response = connection.getresponse()
                self.send_response_only(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in {"connection", "transfer-encoding"}:
                        self.send_header(name, value)
                self.end_headers()
                if self.command == "PUT" and part is not None:
                    events.append(("part", part, response.status))
                if self.command == "DELETE" and "uploadId" in params:
                    events.append(("abort", None, response.status))
                shutil.copyfileobj(response, self.wfile, length=64 * 1024)
            finally:
                connection.close()

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
        worker = threading.Thread(target=proxy.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{proxy.server_port}", events
        finally:
            proxy.shutdown()
            worker.join()


@pytest.mark.objectstore_integration
@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "archive_format,representation,multipart",
    [
        pytest.param("afb", "portable", False, id="afb"),
        pytest.param("afe", "portable", False, id="afe"),
        pytest.param("afe", "portable", True, id="afe-multipart"),
        pytest.param("afe", "native", False, id="afe-native"),
        pytest.param("afb", "native", False, id="afb-native-control"),
    ],
)
def test_bundle_restore_to_s3(
    tmp_path, monkeypatch, archive_format, representation, multipart
):
    from test_encrypted_volume_recovery import keyring, lite_cli, recovery_cli

    if multipart and not _integration_enabled("ANTFLY_S3_MULTIPART_E2E"):
        pytest.skip("set ANTFLY_S3_MULTIPART_E2E=1 to qualify large portable shards")
    location = _remote_backup_location("s3")
    bucket, prefix = location.removeprefix("s3://").split("/", 1)
    aws = shutil.which("aws")
    if not aws:
        pytest.skip("requires AWS CLI to verify staged objects")
    endpoint = os.environ.get("AWS_ENDPOINT_URL")
    s3_endpoint = urlsplit(endpoint or "")
    control_endpoint = os.environ.get("ANTFLY_S3_TEST_CONTROL_ENDPOINT", endpoint)
    aws_prefix = (
        [aws, "--endpoint-url", control_endpoint] if control_endpoint else [aws]
    )

    def s3(*args):
        result = subprocess.run(
            [*aws_prefix, "s3api", *args], capture_output=True, timeout=30
        )
        assert result.returncode == 0, result.stderr.decode(errors="replace")
        return result.stdout

    def objects():
        return json.loads(
            s3("list-objects-v2", "--bucket", bucket, "--prefix", prefix + "/")
        ).get("Contents", [])

    def download_object(name):
        output = tmp_path / "verified-object"
        s3("get-object", "--bucket", bucket, "--key", f"{prefix}/{name}", str(output))
        return output

    connection = f"{BACKUP_CONNECTION}-s3"

    class RemoteRecoveryCluster(ThreeByThreeBackupCluster):
        def _write_config(self):
            super()._write_config()
            config = json.loads(self.config_path.read_text())
            config["connections"][connection] = _e2e_backup_connections()[connection]
            self.config_path.write_text(json.dumps(config))

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    cli = recovery_cli(binary)
    repository = tmp_path / "backup"
    repository.mkdir()
    scratch = tmp_path / "restore-scratch"
    if archive_format == "afb" and representation == "native":
        scratch.mkdir()
    else:
        scratch.write_bytes(b"reserved")
    archive = tmp_path / f"retained.{archive_format}"
    key_args = (
        ["--keyring", keyring(tmp_path / "recovery.json", "recovery")]
        if archive_format == "afe"
        else []
    )
    documents = {
        name: {"body": secrets.token_hex(150 * 1024)}
        for name in ("0:low", "8:middle", "z:high")
    }
    shard_count = 1 if multipart else 3
    if multipart:
        # Build a portable shard over the 64 MiB multipart threshold without
        # putting large seeding transactions through the destination cluster.
        writer = keyring(repository / "writer.json", "writer")
        lite = partial(lite_cli, binary, tmp_path, key=writer)
        database = repository / "source.aflite"
        batch_file = repository / "batch.json"
        lite("init", database)
        lite("index", "drop", database, "--index", "full_text_index_v0")
        batch_file.write_text(json.dumps({"inserts": documents}))
        lite("batch", database, "--file", batch_file)
        for start in range(0, 132, 12):
            batch = {
                f"bulk:{index:03d}": {"body": secrets.token_hex(272 * 1024)}
                for index in range(start, start + 12)
            }
            batch_file.write_text(json.dumps({"inserts": batch}))
            lite("batch", database, "--file", batch_file)
            if start in (0, 120):
                key = "bulk:000" if start == 0 else "bulk:131"
                documents[key] = batch[key]
        lite("backup", database, "--out", archive, *key_args)
    else:
        source = RemoteRecoveryCluster(binary, root_parent=tmp_path)
        try:
            with requests.Session() as session:
                _create_cluster_table_when_admitted(
                    source, session, "source", {"num_shards": 3}
                )
                assert wait_until(
                    lambda: source.fully_replicated_topology("source"), timeout_s=90
                )
                _seed_cluster_docs_when_writable(source, session, "source", documents)
            leader = source.metadata_stable_leader_id(timeout_s=30)
            assert leader is not None
            cli(
                tmp_path,
                "backup",
                "--table",
                "source",
                "--backup-id",
                "retained",
                "--format",
                representation,
                "--url",
                source.metadata_admin_urls[leader - 1],
                "--location",
                repository.as_uri(),
                "--connection",
                BACKUP_CONNECTION,
                "--out",
                archive,
                *key_args,
            )
        finally:
            source.stop()
    shutil.rmtree(repository)

    if archive_format == "afe" and representation == "native":
        inspected = cli(
            tmp_path,
            "backup",
            "inspect",
            "--input",
            archive,
            "--staging-dir",
            scratch,
            *key_args,
        )
        report = json.loads(inspected.stdout)
        assert report["completeness"]["scan_complete"], report
        assert report["inventory"]["documents"] == len(documents), report
        assert report["inventory"]["shards"] == shard_count, report
        assert scratch.read_bytes() == b"reserved"

    target = RemoteRecoveryCluster(binary, root_parent=tmp_path)
    try:
        leader = target.metadata_stable_leader_id(timeout_s=30)
        assert leader is not None
        restore = [
            "restore",
            "--table",
            "recovered",
            "--location",
            location,
            "--connection",
            connection,
            "--url",
            target.metadata_admin_urls[leader - 1],
            "--staging-dir",
            scratch,
            "--wait",
            "--wait-timeout",
            "420" if multipart else "180",
            *key_args,
        ]
        if multipart:
            restore.extend(("--backup-id", "retained"))
        damaged = tmp_path / f"truncated.{archive_format}"
        shutil.copyfile(archive, damaged)
        with damaged.open("r+b") as stream:
            stream.truncate(archive.stat().st_size - 1)
        timeout = 450 if multipart else 200
        assert (
            cli(
                tmp_path, *restore, "--input", damaged, check=False, timeout=timeout
            ).returncode
            != 0
        )
        assert objects() == []
        for url in target.data_api_urls:
            assert requests.get(f"{url}/tables/recovered", timeout=5).status_code == 404
        if classical := os.environ.get("ANTFLY_S3_CLASSICAL_TLS_TEST_ENDPOINT"):
            rejected_endpoints = [classical]
            for name in (
                "ANTFLY_S3_MLKEM768_TEST_ENDPOINT",
                "ANTFLY_S3_CLASSICAL_AUTH_TEST_ENDPOINT",
            ):
                if endpoint := os.environ.get(name):
                    rejected_endpoints.append(endpoint)
            if control_endpoint and urlsplit(control_endpoint).scheme == "http":
                rejected_endpoints.append(control_endpoint)
            for rejected_endpoint in rejected_endpoints:
                with monkeypatch.context() as failure_env:
                    failure_env.setenv("AWS_ENDPOINT_URL", rejected_endpoint)
                    rejected = recovery_cli(binary)(
                        tmp_path,
                        *restore,
                        "--input",
                        archive,
                        check=False,
                        timeout=timeout,
                    )
                assert rejected.returncode != 0, rejected.stdout
                assert objects() == []
                for url in target.data_api_urls:
                    assert (
                        requests.get(f"{url}/tables/recovered", timeout=5).status_code
                        == 404
                    )
        if (
            multipart
            and s3_endpoint.hostname == "127.0.0.1"
            and s3_endpoint.scheme == "http"
        ):
            with _reject_second_upload_part(endpoint) as (proxy, events):
                with monkeypatch.context() as failure_env:
                    failure_env.setenv("AWS_ENDPOINT_URL", proxy)
                    rejected = recovery_cli(binary)(
                        tmp_path,
                        *restore,
                        "--input",
                        archive,
                        check=False,
                        timeout=timeout,
                    )
            assert rejected.returncode != 0, rejected.stdout
            assert events == [
                ("part", "1", 200),
                ("part", "2", 400),
                ("abort", None, 204),
            ], (events, rejected.stderr)
            assert objects() == []
            uploads = json.loads(
                s3(
                    "list-multipart-uploads",
                    "--bucket",
                    bucket,
                    "--prefix",
                    prefix + "/",
                )
            )
            assert not uploads.get("Uploads"), uploads
            for url in target.data_api_urls:
                assert (
                    requests.get(f"{url}/tables/recovered", timeout=5).status_code
                    == 404
                )
        recovered = cli(
            tmp_path, *restore, "--input", archive, check=False, timeout=timeout
        )
        manifest = json.loads(download_object("retained-metadata.json").read_bytes())
        assert len(manifest["shards"]) == shard_count
        native_objects = objects() if representation == "native" else []
        multipart_objects = 0
        for shard in manifest["shards"]:
            if representation == "native":
                tree_prefix = f"{prefix}/{shard['snapshot_path']}/"
                files = sorted(
                    item["Key"].removeprefix(tree_prefix)
                    for item in native_objects
                    if item["Key"].startswith(tree_prefix)
                )
                assert files
                digest = hashlib.sha256(b"antfly-native-backup-tree-v1")
                digest.update(len(files).to_bytes(8, "little"))
                total = 0
                for file in files:
                    encoded = file.encode()
                    data = download_object(f"{shard['snapshot_path']}/{file}")
                    size = data.stat().st_size
                    digest.update(len(encoded).to_bytes(8, "little"))
                    digest.update(encoded)
                    digest.update(size.to_bytes(8, "little"))
                    with data.open("rb") as stream:
                        while block := stream.read(256 * 1024):
                            digest.update(block)
                    total += size
                digest.update(total.to_bytes(8, "little"))
                assert total == shard["artifact_size_bytes"]
                assert digest.hexdigest() == shard["artifact_sha256"]
                continue
            data = download_object(shard["snapshot_path"])
            assert data.stat().st_size == shard["artifact_size_bytes"]
            with data.open("rb") as stream:
                assert (
                    hashlib.file_digest(stream, "sha256").hexdigest()
                    == shard["artifact_sha256"]
                )
            if multipart and data.stat().st_size > 64 * 1024 * 1024:
                info = json.loads(
                    s3(
                        "head-object",
                        "--bucket",
                        bucket,
                        "--key",
                        f"{prefix}/{shard['snapshot_path']}",
                    )
                )
                # Ask S3 for part 1. Its length is smaller than the full
                # object only if the remote service retained multipart layout.
                first = json.loads(
                    s3(
                        "head-object",
                        "--bucket",
                        bucket,
                        "--key",
                        f"{prefix}/{shard['snapshot_path']}",
                        "--part-number",
                        "1",
                    )
                )
                assert info["ContentLength"] == data.stat().st_size
                assert first["PartsCount"] > 1
                assert 0 < first["ContentLength"] < info["ContentLength"]
                multipart_objects += 1
        assert multipart_objects == int(multipart)
        if recovered.returncode != 0:
            pytest.fail(
                recovered.stdout.decode(errors="replace")
                + recovered.stderr.decode(errors="replace")
                + target.debug_logs(),
                pytrace=False,
            )
        if scratch.is_dir():
            assert not list(scratch.iterdir())
        else:
            assert scratch.read_bytes() == b"reserved"
        for path in (archive, damaged, *key_args[1:]):
            path.unlink()
        for process in target.data_procs:
            process.kill()
        for process in target.data_procs:
            process.wait(timeout=30)
        target.restart_crashed_nodes(metadata=False, indices=range(3))
        topology = wait_until(
            lambda: target.fully_replicated_topology(
                "recovered", shard_count=shard_count
            ),
            timeout_s=90,
        )
        assert topology is not None
        _assert_group_local_rows(target, topology, documents)
    finally:
        target.stop()
        for entry in objects():
            s3("delete-object", "--bucket", bucket, "--key", entry["Key"])


@pytest.mark.objectstore_integration
@pytest.mark.parametrize("backend", ["s3", "gs"])
def test_cluster_backup_restore_round_trip_remote_backend(backup_api, backend: str):
    location = _remote_backup_location(backend)
    connection = f"{BACKUP_CONNECTION}-{backend}"
    table_a = f"cluster_{backend}_a_{time.time_ns()}"
    table_b = f"cluster_{backend}_b_{time.time_ns()}"
    backup_id = f"cluster-{backend}-backup-{time.time_ns()}"

    for table_name, title in (
        (table_a, f"{backend.upper()} Backup Alpha"),
        (table_b, f"{backend.upper()} Backup Beta"),
    ):
        created = backup_api.create_table(
            table_name, num_shards=1, description=f"{table_name} docs"
        )
        assert created["name"] == table_name
        batch = backup_api.batch_write(
            table_name,
            inserts={
                "doc:1": {
                    "title": title,
                    "content": f"{title} survives remote backup and restore.",
                }
            },
            sync_level="full_text",
        )
        assert batch["inserted"] == 1
        assert wait_until(
            lambda tn=table_name, title=title, doc_id="doc:1": _top_hit(
                backup_api, tn, title.lower(), doc_id
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

    backup = backup_api.cluster_backup(
        backup_id=backup_id, location=location, connection=connection
    )
    assert backup["backup_id"] == backup_id
    assert backup["status"] == "completed"
    assert {table["name"] for table in backup["tables"]} == {table_a, table_b}

    listed = backup_api.list_backups(location=location, connection=connection)
    backups = listed["backups"]
    matched = [item for item in backups if item["backup_id"] == backup_id]
    assert len(matched) == 1
    assert set(matched[0]["tables"]) == {table_a, table_b}
    assert matched[0]["location"] == location

    backup_api.delete_table(table_a)
    backup_api.delete_table(table_b)
    _wait_until_table_absent(backup_api, table_a, timeout_s=10.0, interval_s=0.5)
    _wait_until_table_absent(backup_api, table_b, timeout_s=10.0, interval_s=0.5)

    restore = backup_api.cluster_restore(
        backup_id=backup_id,
        location=location,
        connection=connection,
        restore_mode="fail_if_exists",
    )
    assert restore["status"] == "completed"
    assert restore["committed_table_count"] == 2
    assert restore["triggered_table_count"] == 0
    assert restore["skipped_table_count"] == 0
    assert restore["failed_table_count"] == 0

    for table_name, expected_title in (
        (table_a, f"{backend.upper()} Backup Alpha"),
        (table_b, f"{backend.upper()} Backup Beta"),
    ):
        restored_doc = wait_until(
            lambda tn=table_name: _lookup_doc(backup_api, tn, "doc:1"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert restored_doc is not None
        assert restored_doc["title"] == expected_title


@contextmanager
def _concurrent_restore_observers(backup_api, expected_titles):
    """Keep independent HTTP sessions active across real owner publication.

    The standalone process keeps its normal background maintenance enabled;
    the compiled-owner suite separately forces maintenance lease overlap.
    """
    stop = threading.Event()
    targets = [
        (table, suffix)
        for table in expected_titles
        for suffix in ("/documents/doc%3A1", "/indexes")
    ]
    ready = [threading.Event() for _ in targets]
    counts = [0] * len(targets)

    def observe(index, table, suffix):
        # The fixture serializes its own session, so sharing that API here
        # would accidentally serialize all reads behind the restore request.
        with requests.Session() as session:
            session.headers["Connection"] = "close"
            try:
                while not stop.is_set():
                    response = session.get(
                        f"{backup_api.url}/tables/{table}{suffix}", timeout=10
                    )
                    if response.status_code in (409, 503):
                        assert publication_retry_delay(response, 0.01) is not None, (
                            response.url,
                            response.status_code,
                            response.text,
                        )
                    else:
                        assert response.status_code == 200, (
                            response.url,
                            response.status_code,
                            response.text,
                        )
                        payload = response.json()
                        if suffix.startswith("/documents/"):
                            assert payload["title"] in expected_titles[table], payload
                        counts[index] += 1
                        ready[index].set()
                    stop.wait(0.01)
            finally:
                ready[index].set()  # Propagate a startup failure through future.result.

    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        futures = [
            pool.submit(observe, index, table, suffix)
            for index, (table, suffix) in enumerate(targets)
        ]
        try:
            for event, future in zip(ready, futures):
                assert event.wait(15), "restore observer failed to start"
                if future.done():
                    future.result()
            assert all(counts), counts
            before = counts.copy()
            yield
        finally:
            failure = sys.exception()
            stop.set()
            observer_failures = []
            for future in futures:
                try:
                    future.result(timeout=15)
                except Exception as error:  # noqa: BLE001 - retain worker errors without masking restore failure
                    observer_failures.append(error)
            print(
                f"restore concurrent observer successes: {dict(zip(targets, counts))}"
            )
            if failure is not None:
                for error in observer_failures:
                    failure.add_note(
                        f"Concurrent restore observer also failed: {error}"
                    )
            elif observer_failures:
                raise observer_failures[0]
            else:
                assert all(after > prior for after, prior in zip(counts, before)), (
                    counts
                )


def test_cluster_restore_modes(backup_api):
    _cluster_restore_modes(backup_api)


def test_cluster_restore_modes_with_concurrent_observers(backup_api):
    _cluster_restore_modes(backup_api, concurrent_observers=True)


def _cluster_restore_modes(backup_api, *, concurrent_observers=False):
    table_a = f"cluster_modes_a_{time.time_ns()}"
    table_b = f"cluster_modes_b_{time.time_ns()}"
    backup_id = f"cluster-modes-{time.time_ns()}"

    for table_name, title in (
        (table_a, "Original Alpha"),
        (table_b, "Original Beta"),
    ):
        created = backup_api.create_table(
            table_name, num_shards=1, description=f"{table_name} docs"
        )
        assert created["name"] == table_name
        _write_single_doc(
            backup_api,
            table_name,
            "doc:1",
            title=title,
            content=f"{title} backup source",
        )
        assert wait_until(
            lambda tn=table_name, title=title, doc_id="doc:1": _top_hit(
                backup_api, tn, title.lower(), doc_id
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

    alias_path = f"/tables/{table_a}/index-aliases/live"
    alias = backup_api._request(
        "PUT",
        alias_path,
        {
            "index": "full_text_index_v0",
            "idempotency_key": "before-overwrite",
            "require": "queryable",
        },
    )
    assert alias.ok, alias.text
    observed = backup_api._request("GET", alias_path)
    assert observed.ok, observed.text
    old_etag = observed.headers["ETag"]

    with tempfile.TemporaryDirectory(prefix="antfly-cluster-modes-") as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.cluster_backup(backup_id=backup_id, location=location)
        assert backup["status"] == "completed"

        fail_resp = backup_api._request(
            "POST",
            "/restore",
            {
                "backup_id": backup_id,
                "location": location,
                "connection": BACKUP_CONNECTION,
                "restore_mode": "fail_if_exists",
            },
        )
        failed_job = _wait_for_terminal_restore_job(backup_api, fail_resp)
        assert failed_job["phase"] == "failed"
        assert failed_job["error"] == "TableAlreadyExists"

        _write_single_doc(
            backup_api, table_a, "doc:1", title="Mutated Alpha", content="mutated alpha"
        )
        _write_single_doc(
            backup_api, table_b, "doc:1", title="Mutated Beta", content="mutated beta"
        )
        mutated_a = wait_until(
            lambda: _lookup_doc(backup_api, table_a, "doc:1"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        mutated_b = wait_until(
            lambda: _lookup_doc(backup_api, table_b, "doc:1"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert mutated_a is not None and mutated_a["title"] == "Mutated Alpha"
        assert mutated_b is not None and mutated_b["title"] == "Mutated Beta"

        skip_restore = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            restore_mode="skip_if_exists",
        )
        assert skip_restore["status"] == "completed"
        assert skip_restore["committed_table_count"] == 0
        assert skip_restore["triggered_table_count"] == 0
        assert skip_restore["skipped_table_count"] == 2
        assert skip_restore["failed_table_count"] == 0

        skipped_a = _lookup_doc(backup_api, table_a, "doc:1")
        skipped_b = _lookup_doc(backup_api, table_b, "doc:1")
        assert skipped_a is not None and skipped_a["title"] == "Mutated Alpha"
        assert skipped_b is not None and skipped_b["title"] == "Mutated Beta"

        observers = (
            _concurrent_restore_observers(
                backup_api,
                {
                    table_a: {"Mutated Alpha", "Original Alpha"},
                    table_b: {"Mutated Beta", "Original Beta"},
                },
            )
            if concurrent_observers
            else nullcontext()
        )
        with observers:
            overwrite_restore = backup_api.cluster_restore(
                backup_id=backup_id,
                location=location,
                restore_mode="overwrite",
                table_names=[table_a, table_b],
            )
            assert overwrite_restore["status"] == "completed", overwrite_restore
            assert overwrite_restore["committed_table_count"] == 2, overwrite_restore
            assert overwrite_restore["triggered_table_count"] == 0, overwrite_restore
            assert overwrite_restore["skipped_table_count"] == 0, overwrite_restore
            assert overwrite_restore["failed_table_count"] == 0, overwrite_restore

        stale = backup_api.s.delete(
            backup_api.url + alias_path,
            headers={"If-Match": old_etag},
            timeout=30,
        )
        assert stale.status_code == 412, stale.text
        restored_alias = backup_api._request("GET", alias_path)
        assert restored_alias.ok, restored_alias.text
        assert restored_alias.json()["index"] == "full_text_index_v0"

        restored_docs = wait_until(
            lambda: _lookup_docs(backup_api, (table_a, table_b), "doc:1"),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert restored_docs is not None
        assert restored_docs[table_a]["title"] == "Original Alpha"
        assert restored_docs[table_b]["title"] == "Original Beta"

        repository = Path(backup_dir)
        aggregate = json.loads(
            (repository / f"{backup_id}-cluster-metadata.json").read_text()
        )
        sibling = next(
            entry
            for entry in aggregate["tables"]
            if _backup_entry_public_name(entry) == table_b
        )
        sibling_manifest = json.loads(
            (repository / f"{sibling['table_backup_id']}-metadata.json").read_text()
        )
        (repository / sibling_manifest["shards"][0]["snapshot_path"]).unlink()

        skip_damaged = backup_api.cluster_restore(
            backup_id=backup_id, location=location, restore_mode="skip_if_exists"
        )
        assert skip_damaged["skipped_table_count"] == 2, skip_damaged

        selective = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            table_names=[table_a],
            restore_mode="overwrite",
        )
        assert selective["status"] == "completed", selective
        assert selective["committed_table_count"] == 1, selective


@pytest.mark.parametrize("backup_format", ["native", "portable"])
def test_partial_cluster_backup_is_not_published_and_can_retry(
    backup_api, backup_format
):
    table_name = f"cluster_partial_{time.time_ns()}"
    missing_table = f"cluster_partial_missing_{time.time_ns()}"
    backup_id = f"cluster-partial-{time.time_ns()}"

    created = backup_api.create_table(
        table_name, num_shards=1, description="partial backup docs"
    )
    assert created["name"] == table_name
    _write_single_doc(
        backup_api,
        table_name,
        "doc:1",
        title="Partial Table",
        content="table survives partial backup",
    )
    assert wait_until(
        lambda: _top_hit(backup_api, table_name, "partial table", "doc:1"),
        timeout_s=60.0,
        interval_s=1.0,
    )

    with tempfile.TemporaryDirectory(prefix="antfly-cluster-partial-") as backup_dir:
        location = _file_location(backup_dir)

        # No existing owner returns per-table failures, not an invalid empty
        # cohort. Its reservation must be released before reusing the ID.
        missing = backup_api.cluster_backup(
            backup_id=backup_id,
            location=location,
            table_names=[missing_table],
            backup_format=backup_format,
        )
        assert missing["status"] == "failed"
        assert missing["tables"][0]["status"] == "failed"
        assert "not found" in missing["tables"][0]["error"]

        backup = backup_api.cluster_backup(
            backup_id=backup_id,
            location=location,
            table_names=[table_name, missing_table],
            backup_format=backup_format,
        )
        assert backup["status"] == "partial"
        by_name = {table["name"]: table for table in backup["tables"]}
        assert by_name[table_name]["status"] == "completed"
        assert by_name[missing_table]["status"] == "failed"
        assert "not found" in by_name[missing_table]["error"]

        # A partial attempt is diagnostic output, not a restorable aggregate.
        # It must remain absent from discovery, and cleanup must release the
        # reservation and all per-table artifacts so the same id is reusable.
        listed = backup_api.list_backups(location=location)
        matched = [item for item in listed["backups"] if item["backup_id"] == backup_id]
        assert matched == []

        created = backup_api.create_table(
            missing_table, num_shards=1, description="retry backup docs"
        )
        assert created["name"] == missing_table
        _write_single_doc(
            backup_api,
            missing_table,
            "doc:2",
            title="Recovered Missing Table",
            content="Recovered Missing Table retry publishes a complete aggregate",
        )
        assert wait_until(
            lambda: _top_hit(
                backup_api, missing_table, "recovered missing table", "doc:2"
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

        retried = backup_api.cluster_backup(
            backup_id=backup_id,
            location=location,
            table_names=[table_name, missing_table],
            backup_format=backup_format,
        )
        assert retried["status"] == "completed"
        assert {table["name"] for table in retried["tables"]} == {
            table_name,
            missing_table,
        }

        listed = backup_api.list_backups(location=location)
        matched = [item for item in listed["backups"] if item["backup_id"] == backup_id]
        assert len(matched) == 1
        assert set(matched[0]["tables"]) == {table_name, missing_table}

        backup_api.delete_table(table_name)
        backup_api.delete_table(missing_table)
        for deleted_table, doc_id in ((table_name, "doc:1"), (missing_table, "doc:2")):
            _wait_until_table_absent(
                backup_api, deleted_table, timeout_s=10.0, interval_s=0.5
            )
            _wait_until_absent(
                backup_api, deleted_table, doc_id, timeout_s=10.0, interval_s=0.5
            )

        restore = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            restore_mode="fail_if_exists",
        )
        assert restore["status"] == "completed"
        assert restore["committed_table_count"] == 2
        assert restore["triggered_table_count"] == 0
        assert restore["skipped_table_count"] == 0
        assert restore["failed_table_count"] == 0

        restored_doc = wait_until(
            lambda: _lookup_doc(backup_api, table_name, "doc:1"),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert restored_doc is not None
        assert restored_doc["title"] == "Partial Table"
        restored_missing_doc = wait_until(
            lambda: _lookup_doc(backup_api, missing_table, "doc:2"),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert restored_missing_doc is not None
        assert restored_missing_doc["title"] == "Recovered Missing Table"


def test_backup_restore_request_validation(backup_api):
    with tempfile.TemporaryDirectory(prefix="antfly-backup-validate-") as backup_dir:
        location = _file_location(backup_dir)
        table_name = f"validate_backup_case_{time.time_ns()}"

        created = backup_api.create_table(table_name, num_shards=1)
        assert created["name"] == table_name

        invalid_cases = (
            ("POST", f"/tables/{table_name}/backup", {}, "invalid backup request"),
            ("POST", f"/tables/{table_name}/restore", {}, "invalid restore request"),
            ("POST", "/backup", {}, "invalid backup request"),
            ("POST", "/restore", {}, "invalid restore request"),
            (
                "POST",
                f"/tables/{table_name}/backup",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                f"/tables/{table_name}/restore",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                "/backup",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                "/restore",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                "/restore",
                {
                    "backup_id": "snap",
                    "location": location,
                    "connection": BACKUP_CONNECTION,
                    "restore_mode": "bogus",
                },
                "invalid restore mode",
            ),
        )

        for method, path, payload, expected in invalid_cases:
            response = backup_api._request(method, path, payload)
            assert response.status_code == 400
            assert expected in response.text

        missing_location = backup_api.s.get(f"{backup_api.url}/backups", timeout=30)
        assert missing_location.status_code == 400
        assert "Missing required query parameter: location" in missing_location.text

        unsupported_location = backup_api.s.get(
            f"{backup_api.url}/backups?location=ftp://bucket/path&connection={BACKUP_CONNECTION}",
            timeout=30,
        )
        assert unsupported_location.status_code == 400
        assert "unsupported backup location" in unsupported_location.text

        encoded_location = backup_api.s.get(
            f"{backup_api.url}/backups",
            params={
                "location": "ftp://bucket/path",
                "connection": BACKUP_CONNECTION,
            },
            timeout=30,
        )
        assert encoded_location.status_code == 400
        assert "unsupported backup location" in encoded_location.text


def test_list_backups_empty_location(backup_api):
    with tempfile.TemporaryDirectory(prefix="antfly-empty-backups-") as backup_dir:
        location = _file_location(backup_dir)
        listed = backup_api.list_backups(location=location)
        assert listed == {"backups": []}


def test_restore_missing_backup_returns_bad_request(backup_api):
    table_name = f"restore_missing_{time.time_ns()}"
    missing_backup_id = f"missing-{time.time_ns()}"

    created = backup_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    with tempfile.TemporaryDirectory(prefix="antfly-missing-restore-") as backup_dir:
        location = _file_location(backup_dir)

        table_restore = backup_api._request(
            "POST",
            f"/tables/{table_name}/restore",
            {
                "backup_id": missing_backup_id,
                "location": location,
                "connection": BACKUP_CONNECTION,
            },
        )
        # Table restore must inspect the manifest before it can authorize every
        # stored destination. A missing manifest is therefore rejected at
        # admission and never consumes a durable job slot.
        assert table_restore.status_code == 400
        assert table_restore.json() == {"error": "invalid backup manifest"}

        cluster_restore = backup_api._request(
            "POST",
            "/restore",
            {
                "backup_id": missing_backup_id,
                "location": location,
                "connection": BACKUP_CONNECTION,
                "restore_mode": "fail_if_exists",
            },
        )
        # Cluster restore also validates repository admission before creating a job.
        assert cluster_restore.status_code == 400, cluster_restore.text
        assert "error" in cluster_restore.json(), cluster_restore.text
