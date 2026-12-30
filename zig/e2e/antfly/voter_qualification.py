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

import json
import signal
import struct
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path

import requests

import test_backup_restore as backup
from encryption_qualification import Evidence, Workload, range_rows
from recovery_files import file_sha256
from test_encrypted_volume_recovery import keyring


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
class Migration:
    workload: Workload
    evidence: Evidence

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
        # QuePaxa retains private restore owners after cancellation. Pin the
        # controller's assignments while the job still exists. A directory
        # on disk alone can never authorize adding a group to a rotation.
        self.cancelled_groups = {}
        if target.backend != "quepaxa":
            return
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
            if self.cancelled_groups:
                assert self.cancelled_plan == pin
            self.cancelled_plan = pin
            self.cancelled_groups[node] = frozenset(groups)

    def _cancelled_receipts(self, target, session):
        # After cancellation the provisioning projection vanishes. Each
        # independently addressed node must still be authorized for each of
        # its tombstones at the same terminal plan revision.
        if not self.cancelled_groups:
            return
        pin = self.cancelled_plan
        plan_id = list(struct.pack("<QQ", *pin["staging"]))
        receipts = {}
        revisions = set()
        for node, groups in self.cancelled_groups.items():
            for group in sorted(groups):

                def observe():
                    owner = target.wait_for_metadata_work_owner()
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
                digest = bytes(result["receipt"])
                assert len(digest) == 32 and any(digest)
                assert receipts.setdefault(group, digest) == digest
        assert len(revisions) == 1 and len(receipts) == len(self.source_topology[1])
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

        with _hold_data_voters(target):
            admitted = submit(restore[-1])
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
        indexes,
        schema_version,
    ):
        assert target.backend == target.data_backend == self.evidence.backend
        assert len(topology[1]) == len(target.data_node_ids) == 3
        assert envelopes and all(
            file_sha256(p) == digest for p, digest in envelopes.items()
        )
        assert bool(indexes) == (self.workload.mode == "document")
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
            "indexes", index_name="full_text" if indexes else "by_body", rows=len(rows)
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
        original = self._roll(target, topology, rows, markers, indexes)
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
        departing = max(
            set(target.data_node_ids) - donors, default=max(target.data_node_ids)
        )
        self._replace(
            target, session, topology, rows, markers, departing, indexes, original
        )

    def _stop_for_rewrap(self, target, topology, rows, index, indexes):
        node = target.data_node_ids[index]
        live = tuple(i for i in range(len(target.data_node_ids)) if i != index)
        for attempt in range(4):
            process = target.data_procs[index]
            process.kill()
            process.wait(timeout=10)
            backup._assert_group_local_rows(
                target, topology, rows, voters=live, consistency="read_index"
            )
            if not indexes:
                return
            pending = indexes.audit(target, topology[1], [node])
            if not pending:
                return
            # A writer can have authenticated appends beyond its last
            # committed checkpoint. Only the engine may recover those.
            assert attempt < 3, ("uncommitted vector WALs", node, len(pending))
            advanced = backup._vector_writer_progress(pending)
            target.restart_crashed_node(metadata=False, index=index)
            backup._assert_group_local_rows(
                target, topology, rows, consistency="read_index"
            )
            assert backup.wait_until(advanced, timeout_s=30, interval_s=0.25), (
                "vector writer did not recover",
                node,
                [wal.name for wal in pending],
            )

    def _roll(self, target, topology, rows, markers, indexes):
        import shutil

        setting = f"ANTFLY_{target.backend.upper()}_PRIMARY_KEYRING"
        predecessor = Path(target.process_env[setting])
        successor = keyring(target.root / "successor.json", "successor")
        history = target.root.parent / "retained-voter"
        voter_ids = tuple(target.data_node_ids)
        identities = set()
        private = set()
        for index, node in enumerate(voter_ids):
            self._stop_for_rewrap(target, topology, rows, index, indexes)
            replica = target._data_volume(node) / f"data-{node}-replicas"
            backup.assert_voter_no_cleartext(replica.parent, node, markers)
            if index == 0:
                # A complete stopped replica is an independent recovery
                # obligation even after every serving envelope has changed.
                shutil.copytree(replica, history, symlinks=True)
            cancelled = self.cancelled_groups.get(node, frozenset())
            assert cancelled.isdisjoint(topology[1])
            groups = sorted(cancelled.union(topology[1]))
            stores, invoke = backup._rewrap_stopped_groups(
                target, replica, groups, predecessor, successor
            )
            assert len(stores) == 1 + 2 * len(groups)
            for name, receipt in stores.items():
                group = name.split("/", 1)[0]
                active = group not in {f"group-{value}" for value in cancelled}
                (identities if active else private).add(receipt["store_id"])
            try:
                copies, _ = self._audit(target, successor, invoke)
            except AssertionError as error:
                raise AssertionError(
                    ("voter inventory", node, sorted(topology[1]), sorted(cancelled))
                ) from error
            if index == 0:
                donor = replica.resolve(strict=True)
                history_manifest = copies
            target.voter_primary_keyrings[node] = successor
            target.restart_crashed_node(metadata=False, index=index)
            backup._assert_group_local_rows(
                target, topology, rows, consistency="read_index"
            )

        assert len(identities) == len(voter_ids) * (1 + 2 * len(topology[1]))
        assert len(private) == 2 * sum(map(len, self.cancelled_groups.values()))
        assert private.isdisjoint(identities)
        target.process_env[setting] = str(successor)
        self.evidence.record(
            "enrollment", stores=len(identities), voters=len(voter_ids)
        )
        self.evidence.record(
            "rotation",
            stores=len(identities),
            cancelled_stores=len(private),
            predecessor="migration",
            successor="successor",
        )
        saved_groups = sorted(
            set(topology[1]).union(self.cancelled_groups.get(voter_ids[0], ()))
        )
        self._retire(
            target,
            saved_groups,
            history.resolve(strict=True),
            predecessor,
            successor,
            identities | private,
            donor,
            history_manifest,
        )
        return identities | private

    @staticmethod
    def _audit(target, successor, invoke):
        copies = json.loads(invoke("--inventory-profile", "rotated"))["copies"]
        roots = [
            Path(row["path"]).parent
            for row in copies
            if row["format"] == "directory_key"
            and Path(row["path"]).parent.name != "change_journal"
        ]
        assert roots
        _, report = backup._audit_rotated_copies(
            target, copies, roots, successor, "migration", predecessor=True
        )
        return copies, report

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
        _, blocked = backup._audit_rotated_copies(
            target, copies, roots, predecessor, "migration"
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
            target, history, groups, predecessor, successor
        )
        assert {row["store_id"] for row in recovered.values()} == set(retained)
        assert all(
            retained[row["store_id"]] != row["sha256"] for row in recovered.values()
        )
        _, report = self._audit(target, successor, invoke)
        assert {row["ref"] for row in report["copies"]} == dependent
        self.evidence.record(
            "retirement",
            blocked_before_rewrap=len(dependent),
            verified_copies=len(report["copies"]),
        )

    def _replace(
        self, target, session, topology, rows, markers, departing, indexes, original
    ):
        drain = backup._VoterDrain(target, topology[1])
        incoming = target.data_node_ids.stop
        with ExitStack() as stack:
            url, _, proc = drain.replace_voter(stack, 0, departing)
            assert drain.survivors == set(target.data_node_ids) - {departing} | {
                incoming
            }
            if target.backend == "quepaxa":
                roots = target._replacement_roots(
                    set(target.data_node_ids) | {incoming}
                )
                for group in topology[1]:
                    target._assert_activation(
                        group, set(target.data_node_ids), drain.survivors, roots
                    )
            stopped = target.data_procs[target.data_node_ids.index(departing)]
            stopped.kill()
            stopped.wait(timeout=10)

            def verify(endpoint):
                backup._assert_local_rows_at(
                    target,
                    target.last_metadata_snapshots[0],
                    [endpoint.removesuffix(backup.ANTFLY_PUBLIC_API_ROOT)],
                    topology,
                    rows,
                    consistency="read_index",
                )
                if indexes:
                    indexes.check_graph(target, indexes.redirected, apis=(endpoint,))

            verify(url)
            proc.kill()
            proc.wait(timeout=10)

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
                if indexes:
                    indexes.audit(target, topology[1], (incoming,))
                return stores

            admitted = audit(markers)
            self.evidence.record(
                "replacement",
                departing=departing,
                incoming=incoming,
                groups=len(topology[1]),
                stores=len(admitted),
                sha256=backup.canonical_json_sha256(admitted),
            )
            # Each range must advance while the new voter is down. A local
            # read of only the pre-restart rows cannot demonstrate rejoin.
            missed = range_rows("offline")
            assert missed.keys().isdisjoint(rows)
            index = target.data_node_ids.index(departing)
            for key, row in missed.items():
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
                missed,
                voters=tuple(i for i in range(3) if i != index),
                consistency="read_index",
            )
            rows = rows | missed
            cold, _, rejoined = stack.enter_context(target.additional_data_frontend())
            verify(cold)
            rejoined.kill()
            rejoined.wait(timeout=10)
            probes = [
                marker
                for row in missed.values()
                for marker in backup._retained_row_markers(row)
            ]
            recovered = audit([*markers, *probes])
            assert recovered == admitted
            self.evidence.record(
                "rejoin",
                node=incoming,
                rows=len(rows),
                missed=len(missed),
                sha256=backup.canonical_json_sha256(recovered),
            )
