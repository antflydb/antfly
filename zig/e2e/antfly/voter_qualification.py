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

"""Voter orchestration for the shared encryption qualification contract."""

import hashlib
import json
import os
import secrets
import shutil
import signal
import stat
import struct
import subprocess
import sys
import threading
import time
import traceback
from collections import Counter
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

import pytest
import requests

import test_backup_restore as backup
from encryption_qualification import (
    VOTER_TEXT_INDEX,
    Evidence,
    Workload,
    assert_index_rows,
    range_rows,
)
from recovery_files import (
    contains_marker,
    file_sha256,
    log_positions,
    recent_log_blocks,
)
from replica_operation import ReplicaOperation, _WORKER
from retained_root import qualify_directory_inventory
from retained_statement_qualification import voter_statement
from detached_operation import operate_detached
from test_encrypted_volume_recovery import keyring

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(SCRIPTS))
    import rewrap_stopped_voter as stopped
    from recovery.authority import pin_file, read_bytes
    from recovery.quepaxa_journals import confirmed_learner_progress
    from recovery.replica_directories import group_projection
    from recovery.operation_voter import (
        capture_voters,
        serve_voter_observer,
        verify_rejoin,
    )


class _InterruptedLearner:
    """Interrupt publication after the learner syncs a real encrypted spool.

    The replacement is small enough that killing a process mid-transfer is
    racy. Block just the final rename for one group and let the metadata
    reconciler retry the failed copy. If the next donor has a different
    cut, prove reuse of the original cut first. Never edit the spool,
    confirmation marker, request or reply.
    """

    def __init__(self, replicas, node, group, markers):
        # The internal route uses the catalog's physical table name.
        self.route = f"/internal/v1/groups/{group}/tables/"
        self.group = group
        self.node = node
        self.markers = tuple(markers)
        self.prefix = replicas / f"group-{group}" / f"node-{node}-learner"
        self.partial = self.prefix.with_suffix(".partial")
        self.progress = self.prefix.with_suffix(".progress")
        self.request = threading.local()
        self.lock = threading.Lock()
        self.failure = self.blocker = self.saved = None
        self.installed_index = None
        self.resumed = False
        self.busy_alternate_index = None

    def attach(self, stack, target):
        from test_managed_raft_upgrade import record_traffic

        original = target._data_node_command
        proxy = None

        def command(node, api_port, peer_port):
            nonlocal proxy
            base = original(node, api_port, peer_port)
            if node != self.node:
                return base
            if proxy is None:
                self.api_port = api_port
                proxy, _ = record_traffic(
                    stack,
                    api_port,
                    None,
                    deny=self.before_copy,
                    before_reply=self.after_copy,
                    record=False,
                )
            return [*base, "--api-advertise-url", proxy]

        stack.callback(self.unblock)
        patch = stack.enter_context(pytest.MonkeyPatch.context())
        patch.setattr(target, "_data_node_command", command)

    def unblock(self):
        if self.blocker is not None:
            self.blocker.rmdir()
            self.blocker = None

    def before_copy(self, path, body):
        self.request.index = None
        if not path.startswith(self.route) or not path.endswith("/quepaxa-successor"):
            return False
        with self.lock:
            try:
                command = json.loads(body)
                action = command["action"]
                if self.installed_index or self.failure or "copy_learner" not in action:
                    return False
                assert command["group"] == self.group
                value = command["plan_digest"]
                digest = value.encode() if isinstance(value, str) else bytes(value)
                assert len(digest) == 32 and any(digest)
                destination = self.prefix.with_name(
                    f"{self.prefix.name}-{digest.hex()}.snapshot"
                )
                if self.blocker is None and self.saved is None:
                    destination.mkdir(parents=True)
                    self.blocker = self.destination = destination
                    self.digest = digest
                assert self.destination == destination
                index = action["copy_learner"]["index"]
                assert type(index) is int and index > 0
                if self.saved is not None:
                    assert path == self.interrupted[0]
                    if index != self.saved[0] and not self.resumed:
                        self._resume_interrupted()
                self.request.index = index
                self.request.body = body
            except Exception as exc:
                # Callbacks run in the recorder's worker thread.
                self.failure = exc
        return False

    @staticmethod
    def identity(path):
        stat = path.stat()
        return stat.st_dev, stat.st_ino, file_sha256(path)

    def _encrypted_cut(self, path, index):
        size = path.stat().st_size
        assert size > 88 + 32
        with path.open("rb") as spool:
            header = spool.read(88)
            assert header[:8] == b"AFQASNP4"
            assert int.from_bytes(header[8:16], "big") == self.group
            assert int.from_bytes(header[24:32], "big") == index
            spool.seek(-32, os.SEEK_END)
            tag = spool.read(32)
        assert not contains_marker(path, self.markers), (
            "learner image contains a plaintext marker",
            self.group,
            index,
        )
        return size, tag

    def _published(self, index, status, payload):
        assert status == 200, ("learner copy failed", self.group, index, status)
        acknowledged = json.loads(payload)["index"]
        assert type(acknowledged) is int and acknowledged == index
        if not self.resumed:
            # The first acknowledgement must publish the interrupted spool
            # itself, whether it came through the proxy or the private retry.
            installed = self.identity(self.destination)
            assert self.saved == (index, installed)
            self.reused_sha256 = installed[2].hex()
        else:
            # The private retry consumed the partial and its marker. A later
            # copy creates a fresh spool, even if a busy alternate made the
            # controller return to the original cut with another donor.
            if index == self.saved[0]:
                assert self.busy_alternate_index is not None
            self._encrypted_cut(self.destination, index)
            installed = self.identity(self.destination)
            assert installed[:2] != self.saved[1][:2]
        self.installed_sha256 = installed[2].hex()
        assert not self.partial.exists() and not self.progress.exists()

    @staticmethod
    def _busy(status, payload):
        return status == 503 and payload == b"TransitionDestinationProvisioningBusy"

    def _resume_interrupted(self):
        # The spool belongs to (plan, index). A different donor may prepare
        # another index and legitimately reset it. Before forwarding that
        # request, send the exact admitted command to the actual receiver.
        path, body = self.interrupted
        deadline = time.monotonic() + 5
        with requests.Session() as session:
            session.trust_env = False
            # Match the successor client's only retryable pre-admission reply.
            for delay in (0, 0.01, 0.025, 0.05, 0.1, 0.2):
                if delay:
                    time.sleep(delay)
                remaining = deadline - time.monotonic()
                assert remaining >= 0.001, "learner retry deadline exceeded"
                reply = session.post(
                    f"http://127.0.0.1:{self.api_port}{path}",
                    data=body,
                    headers={
                        **backup.internal_service_headers(),
                        **backup.setting_authority_header(body, "admin"),
                        "Content-Type": "application/json",
                        "X-Antfly-Timeout-Ms": str(int(remaining * 1000)),
                    },
                    allow_redirects=False,
                    timeout=remaining,
                )
                if not self._busy(reply.status_code, reply.content):
                    break
        self._published(self.saved[0], reply.status_code, reply.content)
        self.resumed = True

    def after_copy(self, path, status, payload):
        index = self.request.index
        if index is None:
            return
        with self.lock:
            if self.installed_index or self.failure:
                return
            if status not in (200, 500):
                if (
                    self._busy(status, payload)
                    and self.resumed
                    and index != self.saved[0]
                ):
                    self.busy_alternate_index = index
                return
            try:
                if self.saved is None:
                    assert status == 500 and self.blocker.is_dir()
                    size, tag = self._encrypted_cut(self.partial, index)
                    # Require the engine's synced marker for this exact cut.
                    marker = confirmed_learner_progress(self.digest, index, tag, size)
                    assert self.progress.read_bytes() == marker
                    self.saved = index, self.identity(self.partial)
                    self.confirmed_bytes = size
                    self.progress_sha256 = hashlib.sha256(marker).hexdigest()
                    self.image_id = tag.hex()
                    self.interrupted = path, self.request.body
                    self.unblock()
                else:
                    self._published(index, status, payload)
                    self.installed_index = index
            except Exception as exc:
                self.failure = exc

    def require_activation(self, ready):
        if self.failure:
            raise self.failure
        assert self.installed_index, ("learner did not resume this cut", self.group)
        assert ready["group"] == self.group
        activation = ready["cut"]["index"]
        assert type(activation) is int and activation >= max(
            self.saved[0], self.installed_index
        )
        assert bytes(ready["plan_digest"]) == self.digest
        # Capture the interrupted image even if another donor moved the
        # committed prefix. Device and inode equality are checked locally.
        return dict(
            receiver=self.node,
            group=self.group,
            plan_blake3=self.digest.hex(),
            interrupted_index=self.saved[0],
            installed_index=self.installed_index,
            republished_after_busy_index=(
                self.busy_alternate_index
                if self.installed_index == self.saved[0]
                else None
            ),
            activation_index=activation,
            image_id=self.image_id,
            confirmed_bytes=self.confirmed_bytes,
            progress_sha256=self.progress_sha256,
            interrupted_sha256=self.saved[1][2].hex(),
            resumed_sha256=self.reused_sha256,
            installed_sha256=self.installed_sha256,
            same_file=True,
            progress_removed=True,
        )


@contextmanager
def _hold_data_voters(target):
    """Fence publication before submitting a job, independent of worker speed."""
    stopped = []
    try:
        for process in target.data_procs:
            process.send_signal(signal.SIGSTOP)
            stopped.append(process)
        yield
    finally:
        for process in stopped:
            if process.poll() is None:
                process.send_signal(signal.SIGCONT)


@contextmanager
def _submit_with_held_voters(operation):
    """Hold data voters at the first verified dispatch through the interruption."""
    # Admission needs fresh root heartbeats. The operation calls the hook
    # only after durably claiming the request, while its original deadline
    # is still in force. A retried turn must keep the same uninterrupted hold.
    with ExitStack() as interruption:
        held = False

        def hold_for_restore():
            nonlocal held
            if not held:
                interruption.enter_context(_hold_data_voters(operation.target))
                held = True

        admitted = operation.submit(before_submit=hold_for_restore)
        assert held, "migration did not reach the qualified restore dispatch"
        yield admitted


def drain_index_writers(nodes, writers):
    # Imported posting sidecars may not own mutation authority. Their
    # writer still owns the authenticated extent, even on an idle follower.
    assert nodes and len(nodes) == len(writers)
    for node, writer in zip(nodes, writers, strict=True):
        assert writer.poll() is None, ("voter exited before drain", node)
        writer.send_signal(signal.SIGTERM)
    statuses = [writer.wait(timeout=30) for writer in writers]
    for node, status in zip(nodes, statuses, strict=True):
        assert status == 0, ("voter drain failed", node, status)


def audit_recovered_indexes(target, groups, indexes, markers, envelopes):
    """Drain every recovered writer, including idle followers, before inspection."""
    assert envelopes
    owners = dict(zip(target.data_node_ids, target.data_procs, strict=True))
    drain_and_audit_indexes(target, groups, indexes, markers, owners, envelopes)


def _wal_close_events(logs, positions):
    # Only this drain interval, and only the engine's bounded error tags.
    causes = {
        b"IndexApplyBusy",
        b"PostingStoreRequiresReopen",
        b"VectorBlockStoreRequiresReopen",
        b"StorageBusy",
        b"Canceled",
        b"DeadlineExceeded",
        b"OutOfMemory",
        b"NoSpaceLeft",
        b"DiskQuota",
    }
    events = {}
    prefix = b"encrypted index WAL publication deferred during close err="
    for path, block in recent_log_blocks(positions):
        counts = Counter()
        for line in block.splitlines():
            _, found, cause = line.rpartition(prefix)
            if found:
                counts[cause.decode("ascii") if cause in causes else "other"] += 1
        if counts:
            events[logs[path]] = dict(counts)
    return events


def _pending_wal_report(pending, notes):
    """Describe the missing publication without paths, document keys or index names."""
    from recovery.index_controls import INDEX_DIRECTORIES

    rows = []
    for wal in sorted(pending)[:6]:
        note = notes.get(wal, {})
        active = note.get("active_extent") or {}
        rows.append(
            dict(
                voter=note.get("voter"),
                group=note.get("group"),
                file=INDEX_DIRECTORIES.get(wal.parent.name, "other"),
                serving_postings=note.get("serving_postings"),
                generation=note.get("generation"),
                size=note.get("size"),
                active=active.get("generation"),
                committed_bytes=active.get("committed_bytes"),
                sealed=len(note.get("sealed_extents", ())),
                checkpoint_at_eof=note.get("checkpoint_at_eof"),
                authority=wal.with_name("AUTHORITY").is_file(),
                repair=any(p.name.startswith(".repair-shadow-") for p in wal.parents),
            )
        )
    return rows


def drain_and_audit_indexes(target, groups, indexes, markers, owners, envelopes=None):
    """Verify exactly the closed writers for a source, replacement or recovered set."""
    # A replacement is addressed by its incoming node ID and is outside
    # data_procs. Never accidentally drain the retired voter in its place.
    nodes = tuple(owners)
    assert nodes and len({id(writer) for writer in owners.values()}) == len(nodes)
    if envelopes is None:
        envelopes = {}
    for path, digest in envelopes.items():
        assert file_sha256(path) == digest, path
    logs = {target.root / f"data-{node}.log": node for node in nodes}
    positions = tuple(log_positions(logs))
    drain_index_writers(nodes, tuple(owners.values()))

    # Audit the actual stopped files. A successful close alone does not
    # establish that every posting and vector WAL has a published extent.
    for path, digest in envelopes.items():
        assert file_sha256(path) == digest, path
    for node in nodes:
        backup.assert_voter_no_cleartext(target._data_volume(node), node, markers)
    notes = {}
    pending = indexes.audit(target, groups, nodes, recovery_notes=notes)
    assert not pending, (
        "uncommitted vector WALs after drain",
        len(pending),
        _pending_wal_report(pending, notes),
        _wal_close_events(logs, positions),
    )


@dataclass(frozen=True)
class _PrimaryCut:
    """The enrolled stores, independent of mutable WAL and index generations."""

    root: Path
    groups: tuple
    stores: dict

    @property
    def store_ids(self):
        return {name: row["store_id"] for name, row in self.stores.items()}

    @property
    def digest(self):
        return backup.canonical_json_sha256(
            {
                name: [row["store_id"], row["sha256"]]
                for name, row in self.stores.items()
            }
        )

    def audit(self, target, successor):
        # Re-enumerate the stopped root. Cold recovery may legitimately
        # advance the WAL and replace index runs. A prior inventory cannot
        # authorize those new bytes or a different directory envelope.
        root = self.root
        authority = root / "root_identity.checkpoint"
        identity = authority.read_bytes()
        assert identity.startswith(b"AFROOTI1") and len(identity) == 32
        root_id = identity[12:28].hex()
        snapshots, roster = {}, {}
        selected = stopped.targets(
            root,
            target.backend,
            root_id,
            self.groups,
            snapshots=snapshots,
            roster=roster,
        )
        return self._audit_selected(
            target, successor, identity, selected, snapshots, roster
        )

    def _audit_selected(self, target, successor, identity, selected, snapshots, roster):
        root = self.root
        root_id = identity[12:28].hex()
        authority = root / "root_identity.checkpoint"
        names = {str(store.relative_to(root)) for store in selected}
        assert names == self.stores.keys()
        controls = {
            store: stopped.storage_controls(
                store, {}, require_logged=store.name == "api-transaction-sessions"
            )
            for store in selected
        }
        args = SimpleNamespace(
            antfly=Path(target.cli_binary),
            inventory_profile="rotated",
            root_id=root_id,
            successor=successor,
            retained_vector_wal=(),
            retained_index_checkpoint=(),
        )
        manifest = stopped.primary_inventory(
            args, root, selected, self.stores, snapshots, controls, {}
        )
        copies, report = _audit_successor(target, successor, manifest["copies"])
        assert stopped.roster_current(roster) and authority.read_bytes() == identity
        receipts = {row["ref"]: row for row in report["copies"]}
        assert len(receipts) == len(copies)
        observed = {}
        for item in copies:
            if item["format"] != "directory_key":
                continue
            name = str(Path(item["path"]).parent.relative_to(root))
            receipt = receipts[item["ref"]]
            assert receipt["wrapping_key_id"] == "successor"
            assert receipt["expected_sha256"] == self.stores[name]["sha256"]
            observed[name] = receipt["object_id"]
        assert observed == self.store_ids
        return dict(
            stores=len(observed),
            verified_copies=len(copies),
            store_ids_sha256=backup.canonical_json_sha256(observed),
            envelopes_sha256=self.digest,
            inventory_sha256=report["inventory_sha256"],
        )


def _retirement_settled(root):
    # Raft removes each entire group by durable rename. Its background
    # worker can still own trash or an intent after metadata permits exit.
    for entry in root.iterdir():
        if entry.name.startswith("group-"):
            return False
        if entry.name in (
            ".antfly-drop-trash",
            ".antfly-drop-repair",
            ".antfly-replica-retirement",
            ".antfly-recovery-quarantine",
        ):
            if not stat.S_ISDIR(entry.lstat().st_mode) or any(entry.iterdir()):
                return False
    return True


def _departure_roles(root, paths):
    """Report only fixed categories and counts, never paths or key material."""

    def role(path):
        parts = path.relative_to(root).parts
        if parts[0] == "data-apply-groups":
            return "group_apply"
        if parts[0] == "data-apply-store":
            return "root_apply"
        if parts[0] == "api-transaction-sessions":
            return "session"
        if parts[0].startswith(".antfly-"):
            return "retirement"
        if "snapshots" in parts:
            return "snapshot"
        if parts[-3:] == ("raft-log", "state-wal", "directory.key"):
            return "wal"
        if "indexes" in parts or any(p.startswith(".repair-shadow-") for p in parts):
            return "index"
        if "change_journal" in parts:
            return "journal"
        if "table-db" in parts:
            return "table"
        return "other"

    return dict(Counter(role(path) for path in paths))


@dataclass(frozen=True)
class _RaftDeparture:
    """An enrolled archive and its separately checked, drained source disk."""

    node: int
    source: Path
    archive: _PrimaryCut
    identity: bytes
    data: dict
    wal: dict
    cancellation: dict

    @classmethod
    def retain(cls, target, node, cut, destination, envelopes, cancellation):
        root = cut.root
        identity = (root / "root_identity.checkpoint").read_bytes()

        def pins(directories):
            return {
                str(path.relative_to(root) / "directory.key"): envelopes[
                    path / "directory.key"
                ].hex()
                for path, _ in directories
            }

        # The independently authenticated cold-start pins exclude the
        # primary stores, which have just been rewrapped under the successor.
        data = pins(backup._data_apply_directories(root, cut.groups, identity))
        wal = pins(backup._raft_wal_directories(root, node, cut.groups, identity))
        # An unpublished native restore can leave apply projections even
        # after the Raft owner has retired the table and consensus trees.
        # Only this node's confirmed assignments are candidates. A physical
        # directory, a keyring match or a recovered digest alone is insufficient.
        assert cancellation["node"] == node and set(cancellation["groups"]).isdisjoint(
            cut.groups
        )
        retained = []
        for group in cancellation["groups"]:
            slot = group_projection(identity[12:28].hex(), group)
            path = root / slot.path
            key = path / "directory.key"
            if key not in envelopes:
                # Cancellation can precede opening the private owner.
                assert not os.path.lexists(path), "unconfirmed Raft apply projection"
                continue
            receipt = backup._verify_directory_key(
                target.cli_binary,
                path,
                slot.owner,
                target.process_env["ANTFLY_RAFT_DATA_KEYRING"],
                "test",
            )
            assert receipt["sha256"] == envelopes[key].hex()
            data[str(key.relative_to(root))] = receipt["sha256"]
            retained.append(group)
        shutil.copytree(root, destination, symlinks=True)
        archive = _PrimaryCut(destination.resolve(strict=True), cut.groups, cut.stores)
        assert archive.root.stat().st_dev == root.stat().st_dev
        return cls(
            node,
            root,
            archive,
            identity,
            data,
            wal,
            dict(cancellation, retained=retained),
        )

    @property
    def binding(self):
        return dict(
            node=self.node,
            primary_sha256=self.archive.digest,
            root_sha256=hashlib.sha256(self.identity).hexdigest(),
            data_sha256=backup.canonical_json_sha256(self.data),
            wal_sha256=backup.canonical_json_sha256(self.wal),
            session_sha256=self.archive.stores["api-transaction-sessions"]["sha256"],
            cancelled_apply=self.cancellation,
        )

    def _check_disk(self, root, primaries, consensus):
        # Scan the entire physical tree, including any nonstandard archive,
        # instead of inferring absence from the active group list alone.
        members, required, generations, _ = stopped.directory_envelope_members(root)
        expected = {
            root / name / "directory.key": row["sha256"]
            for name, row in primaries.items()
        }
        expected.update({root / name: pin for name, pin in consensus.items()})
        if not required <= members or members != expected.keys():
            raise AssertionError(
                "unexpected Raft departure copy",
                "archived" if root == self.archive.root else "drained",
                {
                    "missing": _departure_roles(root, expected.keys() - members),
                    "extra": _departure_roles(root, members - expected.keys()),
                    "unenrolled": _departure_roles(root, required - members),
                },
            )
        assert all(file_sha256(path).hex() == pin for path, pin in expected.items()), (
            "changed Raft departure envelope"
        )
        authority = root / "root_identity.checkpoint"
        generations[authority] = stopped.file_generation(authority.lstat())
        stopped.validate_data_root(root, generations, {}, self.identity[12:28].hex())
        return generations

    def audit(self, target, successor):
        assert target.backend == "raft"
        assert _retirement_settled(self.source), "incomplete Raft replica cleanup"
        archived = self._check_disk(
            self.archive.root, self.archive.stores, self.data | self.wal
        )
        # Group WALs retire with the tables. The session and independent
        # apply projections remain on the physical disk. Recheck their keys
        # and the live session WAL controls against this *stopped* cut.
        owners = stopped.store_owners("raft", self.identity[12:28].hex(), ())
        stores = {name: self.archive.stores[name] for name in owners}
        physical = self._check_disk(self.source, stores, self.data)
        selected = {self.source / name: owner for name, owner in owners.items()}
        snapshots = {
            path: stopped.directory_envelope_members(path) for path in selected
        }
        session = _PrimaryCut(self.source, (), stores)._audit_selected(
            target, successor, self.identity, selected, snapshots, physical
        )
        assert stopped.roster_current(archived)
        return dict(
            **self.binding,
            removed_groups=list(self.archive.groups),
            session_copies=session["verified_copies"],
            session_inventory_sha256=session["inventory_sha256"],
        )


def _audit_successor(target, successor, copies):
    roots = [
        Path(row["path"]).parent
        for row in copies
        if row["format"] == "directory_key"
        and Path(row["path"]).parent.name != "change_journal"
    ]
    assert roots
    inventory, report = backup._audit_rotated_copies(
        target, copies, roots, successor, "migration", predecessor=True
    )
    qualify_directory_inventory(
        SCRIPTS, inventory, roots, report, "migration", blocked=False
    )
    return copies, report


def _job(session, target, job_id, *, cancel=False):
    for base in target.metadata_public_urls:
        try:
            response = session.request(
                "DELETE" if cancel else "GET",
                f"{base}/restore/jobs/{job_id}",
                timeout=5,
            )
        except (requests.ConnectionError, requests.Timeout):
            continue
        if response.status_code == 503 or backup._is_metadata_not_leader_response(
            response
        ):
            continue
        assert response.status_code == 200, response.status_code
        job = response.json()
        assert job["job_id"] == job_id
        return job
    return None


def _pending(session, target, job_id, *, before_cancel=False):
    def inspect():
        job = _job(session, target, job_id)
        if job is None:
            return None
        assert job["phase"] not in ("failed", "succeeded", "cancelled"), job
        # The catalog may have published the range while its data quorum
        # is still down. Never count that intermediate state as recovery.
        cut = (
            job["published_table_count"],
            job["completed_table_count"],
            job["durability_pending_table_count"],
        )
        assert cut[1] == 0 and cut[0] in (0, 1) and cut[2] in (0, 1), cut
        if before_cancel:
            assert cut[0] == 0, cut
        return job if job["attempt_id"] > 0 else None

    job = backup.wait_until(inspect, timeout_s=45, interval_s=0.1)
    assert job is not None, "restore worker did not acquire the migration"
    return job


@dataclass
class _RollingRewrap:
    """Exercise the actual controller and its independent CLI reopens."""

    target: object
    node: int
    groups: dict
    cancelled_authority: object

    def observe(self, *, offline=None, rejoin=False):
        failures = []

        def probe():
            try:
                sample = capture_voters(
                    self.target,
                    self.groups,
                    offline=offline,
                    quepaxa_samples=backup._quepaxa_catalog_samples,
                    cancelled_authority=self.cancelled_authority,
                )
                if rejoin:
                    verify_rejoin(
                        self.groups, self.node, self.before, self.during, sample
                    )
                return sample
            except (
                ValueError,
                FileNotFoundError,
                requests.ConnectionError,
                requests.Timeout,
            ) as exc:
                frames = traceback.extract_tb(exc.__traceback__)
                failures.append(
                    (
                        type(exc).__name__,
                        [(Path(f.filename).name, f.lineno) for f in frames[-2:]],
                    )
                )
                return None

        observed = backup.wait_until(probe, timeout_s=100, interval_s=0.5)
        assert observed, ("stale voter observations", self.node, failures[-2:])
        return observed

    def operate(self, replica, predecessor, successor, stopped_plan, count, inspect):
        root = self.target.root / f"controller-{self.node}"
        root.mkdir(mode=0o700)
        state, mailbox = root / "state", root / "observer"
        for directory in (state, mailbox):
            directory.mkdir(mode=0o700)
        controller_secret, observer_secret = (
            root / "controller.key",
            root / "observer.key",
        )
        for path in (controller_secret, observer_secret):
            with os.fdopen(
                os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
            ) as stream:
                stream.write(secrets.token_bytes(32))
        batch = count // 2
        plan = dict(
            version=1,
            operation_id=secrets.token_hex(16),
            operation="rewrap",
            backend=self.target.backend,
            limits=dict(
                max_rows=batch, max_bytes=16 << 20, memory_bytes=64 << 20, concurrency=1
            ),
            spec=dict(
                antfly=str(Path(self.target.cli_binary).absolute()),
                root=str(replica),
                current=str(predecessor),
                successor=str(successor),
                plan=str(stopped_plan),
                plan_sha256=file_sha256(stopped_plan).hex(),
                groups=self.groups,
                voter=self.node,
                before=self.before,
                observer_dir=str(mailbox),
                observer_secret=str(observer_secret),
                observer_sha256=file_sha256(observer_secret).hex(),
            ),
        )
        path = root / "operation.json"
        path.write_text(json.dumps(plan))
        command = [
            sys.executable,
            "-B",
            "-c",
            _WORKER,
            SCRIPTS,
            "--plan",
            path,
            "--state-dir",
            state,
            "--controller-secret-file",
            controller_secret,
        ]
        previous = None

        def run(action):
            nonlocal previous
            flags = ["--if-match", previous["checkpoint_sha256"]] if previous else []
            result = subprocess.run(
                [*command, action, *flags], capture_output=True, timeout=80
            )
            assert result.stdout, (action, result.returncode)
            report = json.loads(result.stdout)
            # Keep only the private worker's redacted source locations. They
            # are diagnostics for this turn, never part of a durable receipt.
            failure = report.pop("failure", None)
            assert report.get("plan", {}).get(
                "plan_sha256"
            ) == backup.canonical_json_sha256(plan), (
                action,
                report.get("error"),
                failure,
            )
            previous = report
            if action == "advance":
                self.failure = failure
            if result.returncode:
                assert (
                    action == "advance"
                    and report["claimed"]
                    and report["error"]
                    in ("rejected", "observation_unavailable", "deadline", "io", "busy")
                ), (action, report["phase"], report["error"], failure)
                return None
            return report

        with serve_voter_observer(
            self.target,
            plan,
            quepaxa_samples=backup._quepaxa_catalog_samples,
            cancelled_authority=self.cancelled_authority,
        ):
            preview = run("plan")
            assert preview["plan"]["estimated"]["files"] == count
            observed = 0
            interrupted = False
            for _ in range(count + 5):
                report = backup.wait_until(
                    lambda: run("advance"), timeout_s=100, interval_s=0.5
                )
                assert report is not None, (
                    "voter operation",
                    self.node,
                    previous["phase"],
                    previous["error"],
                    self.failure,
                )
                completed = report["progress"]["files"]
                assert 0 <= completed - observed <= batch
                observed = completed
                if not interrupted and completed:
                    assert 0 < completed < count
                    assert run("pause")["paused"]
                    # A new process must recover the exact same private
                    # cursor and the independent reader must agree with it.
                    paused = previous
                    assert run("status") == paused
                    assert len(json.loads(inspect())["pending"]) == count - completed
                    assert not run("resume")["paused"]
                    interrupted = True
                if report["phase"] == "retire":
                    break
            assert interrupted and report["phase"] == "retire" and observed == count
            assert not report["finished"]
            evidence = report["evidence"]
            assert evidence["verify"] == evidence["publish"]
            receipt = evidence["publish"]
            assert receipt["files"] == count and receipt["pending"] == 0
            assert (
                receipt["voter"] == self.node
                and receipt["plan_sha256"] == file_sha256(stopped_plan).hex()
            )
            assert receipt["requires_cold_rejoin"] is True and "retire" not in evidence
            assert run("status") == report
            self.published = receipt
            self.operation = plan
            self.reopen = run
            return receipt

    def _changed_controls(self, stores):
        """On rejection, report only role counts for immutable restart inputs."""
        spec = self.operation["spec"]
        root = Path(spec["root"])
        remaining = self.operation["limits"]["max_bytes"]

        def read(path):
            nonlocal remaining
            if path.resolve(strict=True) != path or path.lstat().st_nlink != 1:
                raise ValueError("invalid control")
            raw = read_bytes(pin_file(path), limit=remaining)
            remaining -= len(raw)
            return raw

        try:
            plan = read(Path(spec["plan"]))
            if hashlib.sha256(plan).hexdigest() != spec["plan_sha256"]:
                return {"plan": "changed"}
            modes = json.loads(plan)["storage_modes"]
        except (OSError, ValueError):
            return {"plan": "unavailable"}
        changed = {}
        for member, expected in (("directory.key", stores), ("wal.protection", modes)):
            paths = []
            for name, receipt in expected.items():
                path = root / name / member
                if not path.is_relative_to(root) or ".." in path.parts:
                    return {"plan": "invalid"}
                try:
                    if hashlib.sha256(read(path)).hexdigest() == receipt["sha256"]:
                        continue
                except (OSError, ValueError):
                    pass
                paths.append(path)
            if paths:
                changed[member] = _departure_roles(root, paths)
        return changed

    def finish(self, stores):
        """A separate worker must admit the same operation on the live voter."""
        with serve_voter_observer(
            self.target,
            self.operation,
            quepaxa_samples=backup._quepaxa_catalog_samples,
            cancelled_authority=self.cancelled_authority,
        ):
            report = backup.wait_until(
                lambda: self.reopen("advance"), timeout_s=100, interval_s=0.5
            )
        assert report is not None, (
            "unverified voter restart",
            self.node,
            self.reopen("status")["error"],
            self.failure,
            self._changed_controls(stores),
        )
        assert report["phase"] == "complete" and report["finished"]
        assert report == self.reopen("status")
        assert report["evidence"]["publish"] == self.published
        recovered = report["evidence"]["retire"]
        for key in ("stopped_cut_sha256", "rejoin_sha256"):
            assert len(bytes.fromhex(recovered[key])) == 32
        assert recovered["stopped_cut_sha256"] != recovered["rejoin_sha256"]
        assert recovered == dict(
            self.published,
            requires_cold_rejoin=False,
            requires_fleet_reconciliation=True,
            keys_destroyed=False,
            stopped_cut_sha256=recovered["stopped_cut_sha256"],
            rejoin_sha256=recovered["rejoin_sha256"],
            live_groups=len(self.groups),
        )


def _probe_voter_indexes(
    session, endpoint, snapshot, topology, table, rows, *, schema_version, absent=()
):
    """Compare the routed result with every group on the incoming voter."""
    deadline = time.monotonic() + 60
    served = assert_index_rows(
        session.post,
        f"{endpoint}/tables/{table}",
        rows,
        schema_version=schema_version,
        text_index=VOTER_TEXT_INDEX,
        absent=absent,
        deadline=deadline,
    )
    table_id, groups = topology
    (physical,) = [t["name"] for t in snapshot["tables"] if t["table_id"] == table_id]
    ranges = [r for r in snapshot["ranges"] if r["table_id"] == table_id]
    assert len(ranges) == len(groups) and {r["group_id"] for r in ranges} == groups
    by_group = {group: {} for group in groups}
    for key, row in rows.items():
        (owner,) = [
            r["group_id"]
            for r in ranges
            if r["start_key"] <= key and (r["end_key"] is None or key < r["end_key"])
        ]
        by_group[owner][key] = row
    assert all(by_group.values()), "missing incoming index probe for a restored range"

    def local_post(url, **options):
        headers = {"Authorization": None, **backup.internal_service_headers()}
        if schema_version is None:
            headers["X-Antfly-Resolved-Indexes"] = "1"
        response = session.post(
            url,
            headers=headers,
            allow_redirects=False,
            **options,
        )
        assert not 300 <= response.status_code < 400, (
            "incoming voter redirected index probe"
        )
        return response

    assert endpoint.endswith(backup.ANTFLY_PUBLIC_API_ROOT)
    base = endpoint.removesuffix(backup.ANTFLY_PUBLIC_API_ROOT)
    local = []
    for group, expected in sorted(by_group.items()):
        local.extend(
            assert_index_rows(
                local_post,
                f"{base}/internal/v1/groups/{group}/tables/{quote(physical, safe='')}",
                expected,
                schema_version=schema_version,
                text_index=VOTER_TEXT_INDEX,
                absent=absent,
                deadline=deadline,
                group_local=True,
            )
        )
    assert sorted(local) == served
    return served, len(by_group)


@dataclass
class Migration:
    workload: Workload
    evidence: Evidence
    controller: Path

    def prepare_cancellation(self, source, session, work, source_topology):
        self.source_topology = source_topology
        # A Raft portable table restore may publish the table name before
        # the first data RPC. Native staging requires hidden owner recovery
        # before publication. Keep the cancelled copy on the encrypted disk.
        if self.evidence.backend != "raft":
            return
        directory = work / "native-cancel"
        directory.mkdir()
        self.native = {
            "connection": backup.BACKUP_CONNECTION,
            "backup_id": "native-cancel",
            "location": backup._file_location(directory),
        }
        receipt = backup._create_native_archive(
            source,
            session,
            dict(self.native, format="native", table_names=[self.workload.table]),
        )
        assert receipt["status"] == "completed"

    def _native_restore(self, target, session):
        def admit():
            for base in target.metadata_public_urls:
                response = session.post(
                    f"{base}/restore",
                    json=dict(self.native, restore_mode="fail_if_exists"),
                    headers={"Idempotency-Key": "cancel-native-migration"},
                    timeout=10,
                )
                if backup._is_metadata_not_leader_response(response):
                    continue
                assert response.status_code == 202, response.status_code
                return response.json()
            return None

        receipt = backup.wait_until(admit, timeout_s=45)
        assert receipt
        return receipt

    def _pin_cancelled_groups(self, target, job):
        # Both adapters require the private assignments before cancellation.
        # Only QuePaxa retains primary owners eligible for the rewrap roster.
        self.cancelled_assignments = {}
        self.cancelled_groups = (
            self.cancelled_assignments if target.backend == "quepaxa" else {}
        )
        owner = target.wait_for_metadata_work_owner() + 1
        for node in target.data_node_ids:
            seen = []

            def assigned():
                pin = backup._wait_for_private_restore_plan(
                    target, owner, job["job_id"], node
                )
                seen.append(len(pin["assignments"]))
                return (
                    pin
                    if len(pin["assignments"]) == len(self.source_topology[1])
                    else None
                )

            pin = backup.wait_until(assigned, timeout_s=15, interval_s=0.25)
            assert pin is not None, (node, sorted(set(seen)))
            assert 0 < pin["staging"][1] <= job["attempt_id"]
            assert set(pin["targets"]) == {self.source_topology[0]}
            destination, groups, _, _ = pin["targets"][self.source_topology[0]]
            assert len(groups) == len(self.source_topology[1])
            assert pin.pop("assignments") == {(destination, group) for group in groups}
            if self.cancelled_assignments:
                assert self.cancelled_plan == pin
            self.cancelled_plan = pin
            self.cancelled_assignments[node] = frozenset(groups)

    def _cancelled_receipts(self, target, session, *, only=None):
        # After cancellation the provisioning projection vanishes. Each
        # independently addressed node must still be authorized for each of
        # its tombstones at the same terminal plan revision.
        pin = self.cancelled_plan
        plan_id = list(struct.pack("<QQ", *pin["staging"]))
        receipts = {}
        revisions = set()
        owner = target.wait_for_metadata_work_owner()
        for node, groups in self.cancelled_assignments.items():
            if only is not None and node != only:
                continue
            for group in sorted(groups):

                def observe():
                    base = target.metadata_admin_urls[owner]
                    response = session.post(
                        base + "/internal/v1/catalog/restore-staging-authority",
                        headers=backup.internal_service_headers(),
                        json=dict(
                            node_id=node,
                            plan_id=plan_id,
                            include_plan=True,
                            receipt=dict(state="canceling", owner_group=group),
                        ),
                        timeout=5,
                        allow_redirects=False,
                    )
                    if response.status_code in (502, 503, 504):
                        return None
                    assert response.status_code == 200, (
                        node,
                        group,
                        response.status_code,
                    )
                    return response.json()

                result = backup.wait_until(observe, timeout_s=30, interval_s=0.25)
                assert (
                    result
                    and result["node_id"] == node
                    and result["plan_id"] == plan_id
                )
                assert (
                    result["metadata_group_id"],
                    result["metadata_incarnation"],
                ) == pin["catalog"]
                progress = result["progress"]
                assert progress["state"] == "canceled" and progress["revision"] > 0
                assert not progress.get("published_owners")
                revisions.add(progress["revision"])
                job = json.loads(result["job_json"])
                assert job["plan"]["id"] == plan_id
                assert bytes(job["plan_digest"]).hex() == pin["plan_digest"]
                assert bytes(job["plan"]["cohort_digest"]).hex() == pin["cohort_digest"]
                encoded = json.dumps(job["plan"], separators=(",", ":")).encode()
                assert hashlib.sha256(encoded).hexdigest() == pin["projection_sha256"]
                digest = bytes(result["receipt"])
                assert len(digest) == 32 and any(digest)
                assert receipts.setdefault(group, digest) == digest
        assert len(revisions) == 1 and len(receipts) == len(self.source_topology[1])
        if target.backend == "raft":
            assert only is None
            self.raft_cancellation = dict(
                plan_blake3=pin["plan_digest"],
                job_id=str(pin["staging"][0]),
                revision=revisions.pop(),
                groups=sorted(receipts),
            )
            return
        if only is not None:
            # Re-read per-owner authority at the terminal revision. These
            # groups have no voting placement and cannot satisfy a quorum.
            assert revisions == {
                self.evidence.observations["cancelled_owners"]["revision"]
            }
            assert receipts == self.cancelled_receipts
            return dict(
                cluster=pin["catalog"][1],
                voter=only,
                plan_blake3=pin["plan_digest"],
                cohort_blake3=pin["cohort_digest"],
                projection_sha256=pin["projection_sha256"],
                revision=revisions.pop(),
                owners={
                    str(group): receipt.hex() for group, receipt in receipts.items()
                },
            )
        self.cancelled_receipts = receipts
        self.evidence.record(
            "cancelled_owners",
            plan_blake3=pin["plan_digest"],
            revision=revisions.pop(),
            groups=len(receipts),
            assignments=sum(map(len, self.cancelled_groups.values())),
        )

    def admit(self, target, session, cli, restore, recovery):
        # Staging is immutable. Never reuse the cancelled destination prefix.
        assert restore[-2] == "--idempotency-key"

        # The connection-owned repeatable-read cohort activates range
        # tracking on the restored tables. Give the cold roster and its
        # replacement a shared SQL preparation authority, independent of
        # the encryption keyrings, as in the snapshot renewal fixture.
        if not any(
            key in target.process_env
            for key in (
                "ANTFLY_SQL_PREPARATION_SECRET",
                "ANTFLY_SQL_PREPARATION_ISSUER",
                "ANTFLY_SQL_PREPARATION_AUTHORITY",
                "ANTFLY_TRUSTED_PRINCIPAL_SECRET",
                "ANTFLY_TRUSTED_PRINCIPAL_ISSUER",
            )
        ):
            target.process_env.update(
                ANTFLY_SQL_PREPARATION_SECRET=secrets.token_hex(32),
                ANTFLY_SQL_PREPARATION_ISSUER="encryption-qualification",
            )

        def submit(key):
            args = list(restore[:-1])
            args[args.index("--location") + 1] += "/" + key
            return json.loads(
                cli(
                    "--output",
                    "json",
                    *args,
                    key,
                    "--keyring",
                    recovery,
                    "--source-sha256",
                    self.evidence.observations["backup"]["sha256"],
                ).stdout
            )

        self.operation = ReplicaOperation(
            target,
            session,
            cli,
            restore,
            recovery,
            self.evidence.observations["backup"]["sha256"],
            self.workload.table,
            quepaxa_samples=backup._quepaxa_catalog_samples,
            controller=self.controller,
        )
        self.operation.prepare()
        with _hold_data_voters(target):
            first = (
                self._native_restore(target, session)
                if self.evidence.backend == "raft"
                else submit("cancel-before-encrypted-publication")
            )
            cancelled_id = first["job_id"]
            captured = _pending(session, target, cancelled_id, before_cancel=True)
            self._pin_cancelled_groups(target, captured)
            assert (
                backup.wait_until(
                    lambda: _job(session, target, cancelled_id, cancel=True),
                    timeout_s=20,
                )
                is not None
            )

        observations = {}

        def cancelled():
            for i, base in enumerate(target.metadata_public_urls):
                try:
                    response = session.get(
                        f"{base}/restore/jobs/{cancelled_id}", timeout=3
                    )
                except (requests.Timeout, requests.ConnectionError):
                    continue
                if (
                    response.status_code == 503
                    or backup._is_metadata_not_leader_response(response)
                ):
                    observations[i] = response.status_code
                    continue
                row = backup._check_response(response)
                assert row["job_id"] == cancelled_id
                observations[i] = (
                    row["phase"],
                    row["attempt_id"],
                    row.get("cancel_requested"),
                    row.get("published_table_count", 0),
                )
                assert row["phase"] not in ("failed", "succeeded"), observations
                if row["phase"] == "cancelled":
                    return row
            return None

        terminal = backup.wait_until(cancelled, timeout_s=120, interval_s=0.25)
        assert terminal and terminal.get("published_table_count", 0) == 0, observations
        assert not target.refresh_table_identity(self.workload.table)
        assert (
            session.get(
                f"{target.data_api_urls[0]}/tables/{self.workload.table}", timeout=10
            ).status_code
            == 404
        )
        self.evidence.record("cancellation", job_id=cancelled_id, published_tables=0)
        self._cancelled_receipts(target, session)

        with _submit_with_held_voters(self.operation) as admitted:
            job_id = admitted["job_id"]
            assert job_id != cancelled_id
            running = _pending(session, target, job_id)
            # Drop the entire data quorum after a durable worker attempt.
            for process in target.data_procs:
                process.kill()
            for process in target.data_procs:
                process.wait(timeout=10)
            observed = _pending(session, target, job_id)
            assert observed["attempt_id"] >= running["attempt_id"]
            self.evidence.record(
                "interruption", job_id=job_id, attempt_id=running["attempt_id"]
            )
        target.restart_crashed_nodes(metadata=False, indices=range(3))
        return admitted

    def wait_for_release(self, target, topology):
        if target.backend != "quepaxa":
            return
        # A committed table can become readable before a follower applies
        # the terminal release. Do not stop it mid-exchange for KEK rotation.
        pending = set()

        def settled():
            pending.clear()
            for node in target.data_node_ids:
                root = target._data_volume(node) / f"data-{node}-replicas"
                for group in set(topology[1]) | self.cancelled_groups[node]:
                    for source in (root / f"group-{group}").glob(
                        "table-db.restore-source-*"
                    ):
                        if not source.is_dir() or ".antfly-generation" in source.name:
                            continue
                        scope = source.name.removeprefix(
                            "table-db.restore-source-"
                        ).removesuffix(".materializing")
                        marker = source / "restore-source.released"
                        try:
                            released = list(source.iterdir()) == [
                                marker
                            ] and marker.read_bytes() == bytes.fromhex(scope)
                        except FileNotFoundError:
                            released = False
                        if not released:
                            pending.add(
                                (
                                    node,
                                    group,
                                    group in self.cancelled_groups[node],
                                    source.suffix == ".materializing",
                                )
                            )
            return not pending

        assert backup.wait_until(settled, timeout_s=30, interval_s=0.25), sorted(
            pending
        )

    def completed(self, terminal):
        before = self.evidence.observations["interruption"]
        assert terminal["job_id"] == before["job_id"]
        assert terminal["attempt_id"] >= before["attempt_id"]
        publication = self.operation.complete_publication()
        assert terminal["table_manifest_sha256"] == publication["table_manifest_sha256"]
        self.evidence.record(
            "resume", job_id=terminal["job_id"], attempt_id=terminal["attempt_id"]
        )

    def cold_recovery(
        self,
        target,
        session,
        topology,
        rows,
        markers,
        envelopes,
        primary_ids,
        indexes,
        schema_version,
    ):
        assert target.backend == target.data_backend == self.evidence.backend
        assert len(topology[1]) == len(target.data_node_ids) == 3
        assert envelopes and all(
            file_sha256(p) == digest for p, digest in envelopes.items()
        )
        assert bool(indexes) == (self.workload.mode == "document")
        self.operation.confirm_restart()
        assert len(primary_ids) == len(target.data_node_ids) * (
            1 + 2 * len(topology[1])
        )
        self.evidence.record(
            "enrollment",
            method="fresh_restore",
            scope="session_table_journal",
            stores=len(primary_ids),
            voters=len(target.data_node_ids),
            groups=sorted(topology[1]),
            store_ids_sha256=backup.canonical_json_sha256(sorted(primary_ids)),
        )
        # The initial relational schema can be version zero.
        assert (schema_version is not None) == (self.workload.mode == "relational")
        self.evidence.record(
            "restore",
            rows=len(self.workload.rows),
            wrong_key_rejected=True,
            encrypted_volume=True,
            stores=len(envelopes),
        )
        self.evidence.record(
            "restart", rows=len(rows), voters=len(target.data_node_ids)
        )
        self.evidence.record(
            "indexes",
            index_name=VOTER_TEXT_INDEX if indexes else "by_body",
            rows=len(rows),
        )
        # These assertions were made on all stopped voters before the cold
        # open. In particular both Raft and QuePaxa verified the apply and
        # consensus logs separately from the table envelopes.
        self.evidence.record(
            "journals", groups=len(topology[1]), voters=len(target.data_node_ids)
        )
        self.evidence.record(
            "artifacts",
            groups=len(topology[1]),
            kind="graph_dense_sparse" if indexes else "relational_secondary",
        )
        if target.backend == "raft":
            # Keep normal retention through restore and cold recovery. The
            # rolling rewrap restarts every voter before the small learner
            # workload needs a fresh encrypted checkpoint on each range.
            target.process_env["ANTFLY_RAFT_CHECKPOINT_ENTRIES"] = "1"
        predecessor, cuts, departure = self._roll(
            target, session, topology, rows, markers, indexes, primary_ids, envelopes
        )
        if target.backend == "raft":
            from raft_migration_checkpoints import prime_raft_checkpoints as prime
        else:
            from quepaxa_migration_checkpoints import prime_quepaxa_checkpoints as prime
        restored_rows = len(rows)
        rows, markers, receipts = prime(
            target, session, self.workload.table, topology, rows, markers
        )
        assert len(receipts) == len(topology[1])
        assert {receipt["group"] for receipt in receipts} == topology[1]
        assert all(receipt["index"] > 0 for receipt in receipts)
        assert len({receipt["sha256"] for receipt in receipts}) == len(receipts)
        if indexes:
            indexes.check_graph(target, indexes.redirected)
        donors = {receipt["node"] for receipt in receipts}
        assert donors <= set(target.data_node_ids)
        self.evidence.record(
            "checkpoints",
            groups=len(receipts),
            priming_rows=len(rows) - restored_rows,
            sha256=backup.canonical_json_sha256(receipts),
        )
        departing = (
            departure.node
            if departure
            else max(
                set(target.data_node_ids) - donors, default=max(target.data_node_ids)
            )
        )
        receiver, placement = self._replace(
            target,
            session,
            topology,
            rows,
            markers,
            departing,
            indexes,
            predecessor,
            schema_version,
        )
        # The receiver and departing voter are stopped. Close the two
        # remaining writers before examining the original and retained disks.
        peers = {
            node: process
            for node, process in zip(
                target.data_node_ids, target.data_procs, strict=True
            )
            if node != departing
        }
        drain_index_writers(tuple(peers), tuple(peers.values()))
        assert all(proc.poll() is not None for proc in target.data_procs)
        incoming = self.evidence.observations["rejoin"]["node"]
        assert placement == sorted(
            [group, node] for group in topology[1] for node in (*peers, incoming)
        )
        cuts[str(incoming)] = receiver
        successor = Path(
            target.process_env[f"ANTFLY_{target.backend.upper()}_PRIMARY_KEYRING"]
        )
        assert len({cut.root for cut in cuts.values()}) == len(cuts) == 5
        inventories = {name: cut.audit(target, successor) for name, cut in cuts.items()}
        retired = {}
        if departure is not None:
            assert departure.source not in {cut.root for cut in cuts.values()}
            retired["raft_departure"] = departure.audit(target, successor)
        observations = self.evidence.observations
        self.evidence.record(
            "post_recovery",
            scope="session_table_journal",
            key_reference="migration",
            successor="successor",
            status="verified_clear",
            key_retirement_authorized=False,
            placement=placement,
            retained_sha256=observations["retained"]["sha256"],
            cold_reopen_sha256=observations["rejoin"]["sha256"],
            released_sha256=observations["reader_rejoin"]["released_sha256"],
            inventories=inventories,
            **retired,
        )

    def _stop_for_rewrap(
        self, target, topology, rows, index, indexes, controller, markers
    ):
        if indexes is None:
            assert self.workload.mode == "relational", "missing document index probes"
        node = target.data_node_ids[index]
        live = tuple(i for i in range(len(target.data_node_ids)) if i != index)
        controller.before = controller.observe()
        process = target.data_procs[index]
        assert process.poll() is None, ("voter exited before stop", node)
        process.kill()
        process.wait(timeout=10)
        backup._assert_group_local_rows(
            target, topology, rows, voters=live, consistency="read_index"
        )
        # Scan the actual crash cut before the owner can reclaim any staged
        # files. Never infer publication from temporary names or elapsed time.
        backup.assert_voter_no_cleartext(target._data_volume(node), node, markers)
        progress = []
        for attempt in range(3):
            target.restart_crashed_node(metadata=False, index=index)
            backup._assert_group_local_rows(
                target, topology, rows, consistency="read_index"
            )
            if indexes is not None:
                indexes.check(
                    target,
                    topology[1],
                    indexes.redirected,
                    receiver=(node, target.data_api_urls[index]),
                )
            # A relational by_body publication can also be interrupted. Reopen
            # and drain its owner under the predecessor before planning rewrap.
            controller.before = controller.observe()
            drain_index_writers((node,), (target.data_procs[index],))
            backup._assert_group_local_rows(
                target, topology, rows, voters=live, consistency="read_index"
            )
            if indexes is None:
                return
            notes = {}
            pending = indexes.audit(target, topology[1], [node], recovery_notes=notes)
            if not pending:
                # A changed CURRENT alone is insufficient. Re-audit the
                # complete stopped store and every previously pending WAL.
                assert all(moved() for moved in progress), (
                    "vector writer did not recover",
                    node,
                )
                return
            # Only the native writer may recover an authenticated suffix.
            # Reopen this voter and exercise its index paths before draining.
            assert attempt < 2, (
                "uncommitted vector WALs",
                node,
                len(pending),
                _pending_wal_report(pending, notes),
            )
            progress.append(backup._vector_writer_progress(pending))

    def _roll(
        self, target, session, topology, rows, markers, indexes, primary_ids, envelopes
    ):
        setting = f"ANTFLY_{target.backend.upper()}_PRIMARY_KEYRING"
        predecessor = Path(target.process_env[setting])
        successor = keyring(target.root / "successor.json", "successor")
        history = target.root.parent / "retained-voter"
        voter_ids = tuple(target.data_node_ids)
        identities = set()
        private = set()
        cuts = {}
        departure = None
        live = {
            str(group): dict(
                voters=list(map(str, voter_ids)), quorum=len(voter_ids) // 2 + 1
            )
            for group in sorted(topology[1])
        }
        for index, node in enumerate(voter_ids):
            authority = (
                partial(self._cancelled_receipts, target, session, only=node)
                if self.cancelled_groups
                else None
            )
            controller = _RollingRewrap(target, node, live, authority)
            self._stop_for_rewrap(
                target, topology, rows, index, indexes, controller, markers
            )
            replica = target._data_volume(node) / f"data-{node}-replicas"
            backup.assert_voter_no_cleartext(replica.parent, node, markers)
            if index == 0:
                # A complete stopped replica is an independent recovery
                # obligation even after every serving envelope has changed.
                shutil.copytree(replica, history, symlinks=True)
            cancelled = self.cancelled_groups.get(node, frozenset())
            assert cancelled.isdisjoint(topology[1])
            groups = sorted(cancelled.union(topology[1]))
            with ExitStack() as reads:
                if index == 0:
                    # Hold the survivor's own cut from before its stopped
                    # peer's rewrap through cold rejoin and catch-up.
                    gateway = target.data_api_urls[1]
                    row = {"body": "rewrapped" + secrets.token_hex(24)}
                    compare = reads.enter_context(
                        voter_statement(
                            session,
                            (target.data_node_ids[1], gateway),
                            self.workload,
                            rows.copy(),
                            rows | {"new": row},
                            evidence=self.evidence,
                            step="reader_rewrap",
                            logs=target.data_log_paths,
                        )
                    )

                stores, invoke = backup._rewrap_stopped_groups(
                    target,
                    replica,
                    groups,
                    predecessor,
                    successor,
                    operate=partial(
                        controller.operate, replica, predecessor, successor
                    ),
                )
                assert len(stores) == 1 + 2 * len(groups)
                cuts[str(node)] = _PrimaryCut(
                    replica.resolve(strict=True), tuple(groups), stores
                )
                for name, receipt in stores.items():
                    group = name.split("/", 1)[0]
                    active = group not in {f"group-{value}" for value in cancelled}
                    (identities if active else private).add(receipt["store_id"])
                try:
                    copies, _ = _audit_successor(
                        target,
                        successor,
                        json.loads(invoke("--inventory-profile", "rotated"))["copies"],
                    )
                except AssertionError as error:
                    raise AssertionError(
                        (
                            "voter inventory",
                            node,
                            sorted(topology[1]),
                            sorted(cancelled),
                        )
                    ) from error
                if index == 0:
                    donor = replica.resolve(strict=True)
                    history_manifest = copies
                elif target.backend == "raft" and node == voter_ids[-1]:
                    # A graceful Raft drain deletes the group directories. Keep
                    # the designated departing voter's own successor image during
                    # its existing stop, separate from voter 4's pre-rotation copy.
                    departure = _RaftDeparture.retain(
                        target,
                        node,
                        cuts[str(node)],
                        target.root.parent / "departing-voter",
                        {
                            path.resolve(strict=True): pin
                            for path, pin in envelopes.items()
                        },
                        dict(self.raft_cancellation, node=node),
                    )
                    cuts[str(node)] = departure.archive
                controller.during = controller.observe(offline=node)
                target.voter_primary_keyrings[node] = successor
                if index == 0:
                    backup._batch_cluster_docs_when_writable(
                        target,
                        session,
                        self.workload.table,
                        inserts={"new": row},
                        api_url=gateway,
                        offline_data=(index,),
                    )
                    rows["new"] = row
                    markers.extend(backup._retained_row_markers(row))
                target.restart_crashed_node(metadata=False, index=index)
                backup._assert_group_local_rows(
                    target, topology, rows, consistency="read_index"
                )
                if index == 0:
                    compare(node, target.data_api_urls[index])
            controller.observe(rejoin=True)
            controller.finish(stores)

        assert identities == primary_ids, "rewrap changed the active store identities"
        assert len(private) == 2 * sum(map(len, self.cancelled_groups.values()))
        assert private.isdisjoint(identities)
        assert (departure is not None) == (target.backend == "raft")
        target.process_env[setting] = str(successor)
        archived = {}
        if departure:
            archived["raft_departure_sha256"] = backup.canonical_json_sha256(
                departure.binding
            )
        self.evidence.record(
            "rewrap",
            scope="session_table_journal",
            stores=len(identities),
            store_ids_sha256=backup.canonical_json_sha256(sorted(identities)),
            voter_envelopes_sha256=backup.canonical_json_sha256(
                {name: cut.digest for name, cut in cuts.items()}
            ),
            cancelled_stores=len(private),
            predecessor="migration",
            successor="successor",
            **archived,
        )
        saved_groups = sorted(
            set(topology[1]).union(self.cancelled_groups.get(voter_ids[0], ()))
        )
        cuts["retained-4"] = self._retire(
            target,
            saved_groups,
            history.resolve(strict=True),
            predecessor,
            successor,
            identities | private,
            donor,
            history_manifest,
        )
        assert cuts["retained-4"].store_ids == cuts["4"].store_ids
        return identities | private, cuts, departure

    def _retire(
        self,
        target,
        groups,
        history,
        predecessor,
        successor,
        live,
        donor,
        history_manifest,
    ):
        identity = (history / "root_identity.checkpoint").read_bytes()
        directories = [backup._session_directory(history, identity)]
        for group in groups:
            directories.extend(
                backup._table_directory_stores(history, group, identity, target.backend)
            )
        retained = {}
        pins = {}
        for store, owner in directories:
            before = backup._verify_directory_key(
                target.cli_binary, store, owner, predecessor, "migration"
            )
            backup._verify_directory_key(
                target.cli_binary,
                store,
                owner,
                successor,
                None,
                require_unavailable=True,
            )
            assert before["store_id"] in live
            retained[before["store_id"]] = before["sha256"]
            pins[store / "directory.key"] = before["sha256"]
        assert len(retained) == len(directories)
        # The ciphertext and owner identities on this independent copy have
        # not changed. Restore the original envelope pins, including those
        # on each dependent WAL control and index, before testing retirement.
        copies = backup._rebase_copies(history_manifest, donor, history)
        assert len(copies) == len(history_manifest)
        roots = []
        for row in copies:
            if row["format"] == "directory_key":
                path = Path(row["path"])
                assert row["sha256"] != pins[path]
                row["sha256"] = pins[path]
                if path.parent.name != "change_journal":
                    roots.append(path.parent)
            if "envelope" in row:
                row["envelope_sha256"] = pins[Path(row["envelope"])]
        assert {
            Path(row["path"]) for row in copies if row["format"] == "directory_key"
        } == pins.keys()
        inventory, blocked = backup._audit_rotated_copies(
            target, copies, roots, predecessor, "migration"
        )
        qualify_directory_inventory(
            SCRIPTS, inventory, roots, blocked, "migration", blocked=True
        )
        dependent = {
            row["ref"] for row in blocked["copies"] if row["status"] == "requires_key"
        }
        assert dependent == {row["ref"] for row in copies}
        self.evidence.record(
            "retained",
            dependencies=len(retained),
            key_reference="migration",
            sha256=backup.canonical_json_sha256(retained),
        )
        recovered, invoke = backup._rewrap_stopped_groups(
            target,
            history,
            groups,
            predecessor,
            successor,
            operate=partial(
                operate_detached,
                target,
                history,
                donor,
                predecessor,
                successor,
                inventory,
            ),
            detached=True,
        )
        assert {row["store_id"] for row in recovered.values()} == set(retained)
        assert all(
            retained[row["store_id"]] != row["sha256"] for row in recovered.values()
        )
        _, report = _audit_successor(
            target,
            successor,
            json.loads(invoke("--inventory-profile", "rotated"))["copies"],
        )
        assert {row["ref"] for row in report["copies"]} == dependent
        cut = _PrimaryCut(history, tuple(groups), recovered)
        self.evidence.record(
            "retirement",
            blocked_before_rewrap=len(dependent),
            verified_copies=len(report["copies"]),
            rewrapped_sha256=cut.digest,
        )
        return cut

    def _replace(
        self,
        target,
        session,
        topology,
        rows,
        markers,
        departing,
        indexes,
        original,
        schema_version,
    ):
        drain = backup._VoterDrain(target, topology[1])
        incoming = target.data_node_ids.stop
        # Pin a checkpoint sentinel before the replacement starts. The
        # same connection must still read that cut after the learner has
        # installed it, stopped, missed writes on each range and rejoined.
        baseline = set(self.workload.rows) | {"new"}
        sentinel = min(rows.keys() - baseline)
        retired = rows[sentinel]["body"]
        missed = range_rows("offline")
        assert missed.keys().isdisjoint(rows)
        updates = missed | {sentinel: {"body": "rewritten" + secrets.token_hex(24)}}
        stable = min(set(target.data_node_ids) - {departing})
        gateway = target.data_api_urls[target.data_node_ids.index(stable)]
        original_cut = {k: rows[k] for k in baseline | {sentinel}}
        with ExitStack() as stack:
            reads = stack.enter_context(ExitStack())
            compare = reads.enter_context(
                voter_statement(
                    session,
                    (stable, gateway),
                    self.workload,
                    original_cut,
                    original_cut | updates,
                    evidence=self.evidence,
                    step="reader_rejoin",
                    logs=(*target.data_log_paths, target.root / f"data-{incoming}.log"),
                )
            )
            if target.backend == "quepaxa":
                learner = _InterruptedLearner(
                    target._data_volume(incoming) / f"data-{incoming}-replicas",
                    incoming,
                    min(topology[1]),
                    markers,
                )
                learner.attach(stack, target)
            url, _, proc = drain.replace_voter(stack, 0, departing)
            assert drain.survivors == set(target.data_node_ids) - {departing} | {
                incoming
            }
            if target.backend == "quepaxa":
                roots = target._replacement_roots(
                    set(target.data_node_ids) | {incoming}
                )
                for group in topology[1]:
                    ready = target._assert_activation(
                        group, set(target.data_node_ids), drain.survivors, roots
                    )
                    if group == learner.group:
                        self.evidence.record(
                            "learner_resume",
                            backup_sha256=self.evidence.observations["backup"][
                                "sha256"
                            ],
                            **learner.require_activation(ready),
                        )
            stopped = target.data_procs[target.data_node_ids.index(departing)]
            if target.backend == "raft":
                root = target._data_volume(departing) / f"data-{departing}-replicas"
                assert backup.wait_until(
                    lambda: _retirement_settled(root), timeout_s=30, interval_s=0.25
                ), ("incomplete Raft replica cleanup", departing)
            stopped.kill()
            stopped.wait(timeout=10)

            # Probe the same four restored rows and one checkpoint sentinel.
            # Rewriting only the sentinel leaves the graph and vector controls
            # unchanged, regardless of how many priming batches were required.
            index_name = VOTER_TEXT_INDEX if indexes else "by_body"

            def verify(endpoint, *, changed=()):
                backup._assert_local_rows_at(
                    target,
                    target.last_metadata_snapshots[0],
                    [endpoint.removesuffix(backup.ANTFLY_PUBLIC_API_ROOT)],
                    topology,
                    rows,
                    consistency="read_index",
                )
                if indexes:
                    # Row and graph readiness do not establish publication of
                    # the learner's dense checkpoint. Check the serving API and
                    # wait for its own files before stopping this voter. The
                    # offline audit still authenticates every checkpoint member.
                    indexes.check(
                        target,
                        topology[1],
                        indexes.redirected,
                        receiver=(incoming, endpoint),
                    )
                # Local primary reads do not establish index publication.
                expected = baseline | {sentinel} | set(changed)
                return _probe_voter_indexes(
                    session,
                    endpoint,
                    target.last_metadata_snapshots[0],
                    topology,
                    self.workload.table,
                    {key: rows[key] for key in sorted(expected)},
                    schema_version=schema_version,
                    absent=(retired,) if changed else (),
                )

            def stop_and_check(writer, probes):
                if indexes:
                    drain_and_audit_indexes(
                        target, topology[1], indexes, probes, {incoming: writer}
                    )
                else:
                    writer.kill()
                    writer.wait(timeout=10)

            def audit(probes):
                backup.assert_voter_no_cleartext(
                    target._data_volume(incoming), incoming, probes
                )
                keys = {
                    Path(value): json.loads(Path(value).read_bytes())["active"]
                    for key, value in target.process_env.items()
                    if key
                    in (
                        "ANTFLY_RAFT_PRIMARY_KEYRING",
                        "ANTFLY_RAFT_WAL_KEYRING",
                        "ANTFLY_RAFT_DATA_KEYRING",
                    )
                }
                inventory = []
                stores = backup._assert_table_protection(
                    target,
                    topology[1],
                    probes,
                    selected_nodes=(incoming,),
                    inventory=inventory,
                    raft_key_ids=keys,
                    quepaxa_epoch=2,
                )
                # One session and one apply root. Each group has a table,
                # change journal, apply projection and consensus WAL.
                assert len(stores) == 2 + 4 * len(topology[1])
                assert original.isdisjoint(stores.values())
                primary = Path(
                    target.process_env[
                        f"ANTFLY_{target.backend.upper()}_PRIMARY_KEYRING"
                    ]
                )
                assert sum(
                    Path(ring) == primary for _, _, ring, _ in inventory
                ) == 1 + 2 * len(topology[1])
                assert json.loads(primary.read_bytes())["active"] == "successor"
                root = target._data_volume(incoming) / f"data-{incoming}-replicas"
                cut = _PrimaryCut(
                    root.resolve(strict=True),
                    tuple(sorted(topology[1])),
                    {
                        str(path.relative_to(root)): receipt
                        for path, _, ring, receipt in inventory
                        if Path(ring) == primary
                    },
                )
                return stores, cut

            initial, initial_local_groups = verify(url)
            stop_and_check(proc, markers)
            admitted, accepted = audit(markers)
            if indexes:
                # Keep the hard loss before the missed writes. The closed
                # audit above authenticated the published generation. Inspect
                # the crash cut before its owner can reclaim any staged files,
                # then require publication again after cold catch-up.
                active, _, writer = stack.enter_context(
                    target.additional_data_frontend()
                )
                assert verify(active) == (initial, initial_local_groups)
                writer.kill()
                writer.wait(timeout=10)
                crash, crashed_cut = audit(markers)
                assert crash == admitted and crashed_cut.digest == accepted.digest
            self.evidence.record(
                "replacement",
                departing=departing,
                incoming=incoming,
                groups=len(topology[1]),
                stores=len(admitted),
                index_name=index_name,
                indexed_rows=len(initial),
                local_index_groups=initial_local_groups,
                sha256=backup.canonical_json_sha256(admitted),
                primary_sha256=accepted.digest,
            )
            # Each range must advance while the new voter is down. A local
            # read of only the pre-restart rows cannot demonstrate rejoin.
            index = target.data_node_ids.index(departing)
            for key, row in updates.items():
                backup._batch_cluster_docs_when_writable(
                    target,
                    session,
                    self.workload.table,
                    inserts={key: row},
                    offline_data=(index,),
                )
            backup._assert_group_local_rows(
                target,
                topology,
                updates,
                voters=tuple(i for i in range(3) if i != index),
                consistency="read_index",
            )
            rows = rows | updates
            cold, _, rejoined = stack.enter_context(target.additional_data_frontend())
            indexed, rejoined_local_groups = verify(cold, changed=missed)
            compare(incoming, cold)
            reads.close()
            probes = [
                marker
                for row in updates.values()
                for marker in backup._retained_row_markers(row)
            ]
            stop_and_check(rejoined, [*markers, *probes])
            recovered, cold_cut = audit([*markers, *probes])
            assert recovered == admitted and cold_cut.digest == accepted.digest
            self.evidence.record(
                "rejoin",
                node=incoming,
                rows=len(rows),
                missed=len(missed),
                index_name=index_name,
                indexed_rows=len(indexed),
                local_index_groups=rejoined_local_groups,
                missed_indexed=len(missed.keys() & set(indexed)),
                retired_body_absent=True,
                sha256=backup.canonical_json_sha256(recovered),
                primary_sha256=cold_cut.digest,
            )
            (placement,) = drain.placements
            return cold_cut, placement
