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
import os
import secrets
import subprocess
import sys
import traceback
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
import pytest
import test_backup_restore as storage
import test_replication_conformance as replication
import test_standby as ha
from helpers import wait_until
from recovery_files import file_sha256
from retained_root import (
    audit_standby_metadata_retirement,
    qualify_directory_inventory,
    standby_metadata_register,
    standby_seed_roots,
)
from retained_statement_qualification import StandbyPage

_SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(_SCRIPTS))
    from recovery.operation_standby_rewrap import capture_roles, serve_standby_observer
    from recovery.standby_inventory import standalone_directory

_OWNER = "antfly/standalone/metadata/v1"
_LIVE_PRIMARY = "metadata-primary-live"
_ROTATION = storage.envelope_rotation

# Keep implementation diagnostics in the fixture. Never include exception
# text, native arguments, file contents, configuration or local paths.
_RECOVERY_WORKER = """
import json, sys, traceback
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import encryption_operation
from recovery.operations import OperationFailed
try:
    report = encryption_operation.run(sys.argv[2:])
except Exception as exc:
    cause = exc.__cause__ if isinstance(exc,OperationFailed) else exc
    print(json.dumps(dict(
        phase=exc.report["phase"] if isinstance(exc,OperationFailed) else "control",
        error=type(cause).__name__,
        where=[[Path(frame.filename).name,frame.lineno] for frame in traceback.extract_tb(cause.__traceback__)]
    )))
    raise SystemExit(1)
print(json.dumps(report))
"""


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
    retained, capture_audit = ha._audit_metadata_seed(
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
        "checkpoints",
        generation=generation,
        sha256=digest,
        size_bytes=size,
        topology_sha256=capture_audit["topology_sha256"],
        checkpoint_sha256=capture_audit["checkpoint_sha256"],
    )
    # Pin the archive independently while the just-installed seed is live.
    receipt = cluster.root / "standby-staging" / ".antfly-ha-seed-receipt.json"
    pin = dict(
        archive_receipt=str(receipt.resolve(strict=True)),
        archive_receipt_sha256=file_sha256(receipt).hex(),
        capture_receipt_sha256=capture["capture_receipt_sha256"],
        total_bytes=json.loads(receipt.read_bytes())["total_bytes"],
        topology_sha256=file_sha256(
            retained / "generations" / generation / "content" / "TOPOLOGY.json"
        ).hex(),
    )
    return pin, generation, binding, retained, digest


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
    evidence.record(
        "enrollment",
        method="restore_and_seed",
        scope="standby_metadata",
        stores=len(enrolled),
        **cluster.seed_identity(),
    )
    return enrolled


def _secret(path):
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
    ) as f:
        f.write(secrets.token_bytes(32))


def _controller(home, plan):
    state = home / "state"
    state.mkdir(mode=0o700)
    secret = home / "controller"
    _secret(secret)
    # Feed each controller the same plan without persisting a second
    # copy of the topology. The journal pins its canonical digest.
    source = json.dumps(plan, allow_nan=False).encode()
    command = [
        sys.executable,
        "-B",
        "-c",
        _RECOVERY_WORKER,
        _SCRIPTS,
        "--plan",
        "-",
        "--state-dir",
        state,
        "--controller-secret-file",
        secret,
        "--timeout-seconds",
        "120",
    ]

    def turn(action, *options):
        reply = subprocess.run(
            [*command, action, *options], input=source, capture_output=True, timeout=130
        )
        assert reply.stdout, (action, reply.returncode)
        report = json.loads(reply.stdout)
        assert reply.returncode == 0, (
            action,
            report.get("phase"),
            report.get("error"),
            report.get("where"),
        )
        return report

    return turn


class _StandbyReconnecting(AssertionError):
    pass


def _reconnecting(exc):
    # Match the single, fixed rejection raised by capture_roles. Never
    # forward exception text or interpret identity or fence errors as lag.
    return type(exc) is ValueError and exc.args == ("standby has not reconnected",)


@contextmanager
def _observe(cluster, plan):
    failures = []
    reconnecting = []

    def rejected(exc):
        reconnecting.append(_reconnecting(exc))
        failures.append(
            (
                type(exc).__name__,
                [
                    (Path(frame.filename).name, frame.lineno)
                    for frame in traceback.extract_tb(exc.__traceback__)
                ],
            )
        )

    try:
        with serve_standby_observer(cluster, plan, observation_error=rejected):
            yield
    except AssertionError as exc:
        if failures:
            failure = _StandbyReconnecting if all(reconnecting) else AssertionError
            raise failure(("standby observation rejected", failures[-1])) from exc
        raise


def _confirm_rejoin(cluster, plan, turn, report, ready):
    # A pull can lose connectivity between readiness and a later challenge
    # in this read-only turn. Repeat the full turn only on the exact held
    # checkpoint. The controller still has to admit every live observation.
    for attempt in range(4):
        ready()
        try:
            with _observe(cluster, plan):
                return turn("advance", "--if-match", report["checkpoint_sha256"])
        except _StandbyReconnecting:
            if attempt == 3:
                raise
            current = turn("status")
            assert current["phase"] == "retire" and current["claimed"]
            assert current["error"] == "observation_unavailable"
            assert current["attempts"] == report["attempts"] + 1
            for field in ("plan", "evidence", "progress_sha256", "turns"):
                assert current[field] == report[field], field
            report = current


def _audit_live_key(
    binary,
    stores,
    ring,
    manifest,
    live,
    expected,
    *,
    envelope_pin,
    profiles=None,
    retained_roots=None,
    standby_scope=None,
    recovered=None,
):
    """Replay a real dependency first and require clearance on the recovered pair."""
    blocked = profiles is None
    assert set(expected) == (
        {_LIVE_PRIMARY}
        if blocked
        else {"metadata", "metadata-primary", "metadata-standby"}
    )
    assert live["wrapping_key_id"] == _LIVE_PRIMARY
    command = [
        sys.executable,
        _SCRIPTS / "verify_retained_backup_keys.py",
        manifest,
        "--antfly",
        binary,
        "--require-key-descriptors",
        *(arg for store in stores for arg in ("--directory-envelope-root", store)),
        "--standalone-metadata-keyring",
        ring,
        "--retiring-key",
        _LIVE_PRIMARY,
    ]
    if profiles is not None:
        command.extend(("--keyring-profiles", profiles))
    audit = subprocess.run(command, capture_output=True, timeout=90)
    assert audit.returncode == int(blocked), (
        "primary retirement preflight"
        if blocked
        else "primary retirement after recovery",
        audit.returncode,
    )
    report = json.loads(audit.stdout)
    assert report["status"] == (
        "retirement_dependency" if blocked else "verified_clear"
    )
    rows = {row["ref"]: row for row in report["copies"]}
    assert len(rows) == len(report["copies"]) == sum(map(len, expected.values()))
    for key, refs in expected.items():
        for ref in refs:
            item = rows[ref]
            assert (
                item["key_dependency"]["key_reference"]
                == item["wrapping_key_id"]
                == key
            )
            assert item["status"] == (
                "requires_key" if key == _LIVE_PRIMARY else "verified_other_key"
            )
    # A replacement store, a different catalog, or an empty scan must never
    # count as releasing the primary key that actually served the replay.
    primary = _LIVE_PRIMARY if blocked else "metadata-primary"
    (envelope,) = (
        rows[ref] for ref in expected[primary] if rows[ref]["format"] == "directory_key"
    )
    assert envelope["object_id"] == live["store_id"]
    digest = file_sha256(stores[0] / "directory.key").hex()
    assert envelope["expected_sha256"] == digest
    assert (digest == live["sha256"]) is blocked
    if not blocked:
        # Keep the promoted metadata store tied to its independent
        # enrollment. A healthy unrelated standby cannot clear this key.
        (promoted,) = (
            rows[ref]
            for ref in expected["metadata-standby"]
            if rows[ref]["format"] == "directory_key"
        )
        assert promoted["object_id"] == standby_scope != live["store_id"]
        assert (
            promoted["expected_sha256"]
            == file_sha256(stores[1] / "directory.key").hex()
        )
        assert report["inventory_sha256"] == file_sha256(manifest).hex()
    proof = qualify_directory_inventory(
        _SCRIPTS,
        manifest,
        stores,
        report,
        _LIVE_PRIMARY,
        blocked=blocked,
        envelope_pin=envelope_pin,
        retained_roots=retained_roots,
    )
    (scope,) = proof["scopes"]
    if not blocked:
        # Compare both immutable copies to the worker's cold recovery. A key
        # index alone only proves that they depend on the same wrapping key.
        assert recovered is not None
        seeds = [
            row
            for row in scope["resources"]
            if row["resource"]["format"] == "metadata_seed"
        ]
        assert len(seeds) == 2
        assert {row["resource"]["ref"] for row in seeds} == expected["metadata"]
        for row in seeds:
            assert row["sha256"] == recovered["metadata_sha256"]
            assert row["standby_seed"] == {
                field: recovered[field]
                for field in ("generation", "topology_sha256", "checkpoint_sha256")
            }
    assert {
        (key["key_reference"], key["key_version"]): {
            scope["resources"][use["resource_index"]]["resource"]["ref"]
            for use in key["resources"]
        }
        for key in proof["key_index"]
    } == {(key, None): refs for key, refs in expected.items()}
    return len(rows), report["status"]


@contextmanager
def _rotate(cluster, node, store, before, ring, key_id, successor, other, lsn):
    """The harness owns process control. The worker must prove cold return."""

    def ready():
        # A primary restart leaves the standby's last successful timestamp
        # and durable LSN intact. Require a new successful pull and the
        # primary's exact slot acknowledgement after every restart or retry.
        snapshot = ha._wait_for_standby_applied(
            cluster, lsn, require_live_replication=True
        )
        previous = snapshot["last_success_ns"]

        def next_round():
            current = cluster.standby.admin_get("/status", request_timeout_s=2)[
                "snapshot"
            ]
            return (
                (current.get("last_success_ns") or 0) > previous
                and current.get("last_error") is None
                and current["received_lsn"] == current["applied_lsn"] == lsn
            )

        assert wait_until(next_round, timeout_s=20, interval_s=0.2), (
            "no fresh standby acknowledgement",
            lsn,
        )
        slot = ha._wait_for_primary_slot_applied(
            cluster, cluster.standby.slot_name, lsn
        )
        assert slot["received_lsn"] == slot["applied_lsn"] == lsn
        assert slot["active"] is True and slot["reseed_required"] is False

    for attempt in range(4):
        ready()
        try:
            authority = capture_roles(cluster)
            break
        except ValueError as exc:
            if not _reconnecting(exc) or attempt == 3:
                raise
    assert authority["primary"]["lsn"] == authority["standby"]["lsn"] == lsn
    with TemporaryDirectory(dir=cluster.root) as work:
        home = Path(work).resolve(strict=True)
        scratch, mailbox = home / "scratch", home / "observer"
        scratch.mkdir(mode=0o700)
        mailbox.mkdir(mode=0o700)
        secret = home / "observer.key"
        _secret(secret)
        inputs = dict(
            antfly=Path(node.binary).resolve(strict=True),
            current=ring,
            successor=successor,
            counterpart=other,
        )
        peer = cluster.primary if node is cluster.standby else cluster.standby
        peer_store = (
            peer.node_root / "metadata/local-state/metadata-apply-store"
        ).resolve(strict=True)
        peer_receipt = _ROTATION.verify(
            peer.binary,
            peer_store,
            _OWNER,
            peer.metadata_keyring or ring,
            ("metadata" if peer is cluster.primary else "metadata-standby",),
        )
        plan = dict(
            version=1,
            operation_id=secrets.token_hex(16),
            backend="hot_standby",
            operation="rewrap",
            limits=dict(
                max_rows=1, max_bytes=8 << 30, memory_bytes=128 << 20, concurrency=1
            ),
            spec=dict(
                root=str(cluster.root),
                role=node.role,
                before=authority,
                predecessor=before,
                peer_receipt=peer_receipt,
                observer_dir=str(mailbox),
                observer_secret=str(secret),
                observer_sha256=file_sha256(secret).hex(),
                scratch=str(scratch),
                **{k: str(v) for k, v in inputs.items()},
                **{k + "_sha256": file_sha256(v).hex() for k, v in inputs.items()},
            ),
        )
        turn = _controller(home, plan)
        preview = turn("plan")
        assert preview["plan"]["estimated"]["files"] == 1
        node.stop()
        blocked = None
        if before["wrapping_key_id"] == _LIVE_PRIMARY:
            # Only this role is stopped. Establish the dependency before
            # permitting the controller to touch its original envelope.
            assert node is cluster.primary
            envelope_pin = standby_metadata_register(home, [store])
            copies = standalone_directory(store, {}, 1)
            assert {"wal_protection", "wal_current"} <= {
                row.get("kind") for row in copies
            }
            manifest = home / "primary.json"
            manifest.write_text(json.dumps(dict(version=1, copies=copies)))
            blocked, _ = _audit_live_key(
                node.binary,
                [store],
                ring,
                manifest,
                before,
                {_LIVE_PRIMARY: {row["ref"] for row in copies}},
                envelope_pin=envelope_pin,
            )
        with _observe(cluster, plan):
            prepared = turn("advance", "--max-turns", "2")
            assert prepared["phase"] == "execute"
            paused = turn("pause", "--if-match", prepared["checkpoint_sha256"])
            assert paused["paused"] and turn("status") == paused
            resumed = turn("resume", "--if-match", paused["checkpoint_sha256"])
            report = turn(
                "advance",
                "--max-turns",
                "6",
                "--if-match",
                resumed["checkpoint_sha256"],
            )
        assert report["phase"] == "retire" and not report["finished"]
        published = report["evidence"]["publish"]
        assert published == report["evidence"]["verify"]
        assert published["requires_cold_rejoin"] and published["counterpart_rejected"]
        assert published["peer_store_id"] == peer_receipt["store_id"]
        assert (
            published["independent_role_keys"] and not published["promotion_fence_held"]
        )
        assert published["peer_on_successor"] is (peer is cluster.standby)
        assert (
            published["acknowledged_lsn"] == lsn
            and published["store_id"] == before["store_id"]
        )
        assert (
            published["envelope_sha256"] == file_sha256(store / "directory.key").hex()
        )
        assert published["original_authority_sha256"] == ha._canonical_json_sha256(
            authority
        )
        node.metadata_keyring = successor
        node.start()
        ready()
        # Verify actual data and any client retry under the rejoined role
        # before allowing the operation to leave the publication barrier.
        yield blocked
        done = _confirm_rejoin(cluster, plan, turn, report, ready)
        assert done["phase"] == "complete" and done == turn("status")
        assert done["evidence"]["publish"] == published
        recovered = done["evidence"]["retire"]
        assert not recovered["requires_cold_rejoin"] and not recovered["keys_destroyed"]
        assert recovered["requires_fleet_reconciliation"]
        assert key_id in done["plan"]["dependencies"]
        assert not list(scratch.iterdir())


@dataclass(frozen=True)
class _Acknowledged:
    key: str
    batch: dict
    lsn: int
    committed: tuple
    receipt: dict
    rewritten_key: str
    rewritten: tuple
    retired_body: str
    retained_page: StandbyPage


def _replay(backend, workload, monkeypatch, evidence):
    key = "standby-recovery"
    # Keep an unchanged control on either side of the rewritten row. Both
    # updates must share the original pending RemoteApply decision.
    rewritten_key = sorted(workload.rows)[1]
    before, version = backend.lookup(rewritten_key, mounting=True)
    assert before == workload.rows[rewritten_key]
    page = StandbyPage.capture(backend, workload)
    changed = {"body": "rewritten" + secrets.token_hex(24)}
    assert before["body"] != changed["body"]
    batch = {
        "sync_level": "write",
        "inserts": {"later": workload.later, rewritten_key: changed},
    }
    lsn, committed, response = replication._recover_pending_standby_batch(
        backend, monkeypatch, key, batch, "later", workload.later
    )
    assert response.status_code == 201, response.text
    receipt = response.json()
    assert receipt == {
        "status": "committed",
        "inserted": 2,
        "deleted": 0,
        "transformed": 0,
    }
    rewritten = backend.lookup(rewritten_key)
    assert rewritten[0] == changed and rewritten[1] != version
    updated = replace(workload, rows=workload.rows | {rewritten_key: changed})
    _standby_rows(backend.owner, updated, include_later=True)
    retained = page.resume(backend)
    _, control = page.assert_current(backend, updated)
    evidence.record_reader("reader_replay", lsn=lsn, **retained, **control)
    evidence.record(
        "acknowledgement",
        lsn=lsn,
        inserted=receipt["inserted"],
        sync_mode="remote_apply",
        changed_policy_rejected=True,
    )
    evidence.record("replay", lsn=lsn, rows=len(updated.rows) + 1, rewritten_rows=1)
    return updated, _Acknowledged(
        key,
        batch,
        lsn,
        committed,
        receipt,
        rewritten_key,
        rewritten,
        before["body"],
        page,
    )


def _promote(
    backend, workload, acknowledged, primary_ring, monkeypatch, evidence, offline
):
    cluster = backend.owner
    key, batch, lsn = acknowledged.key, acknowledged.batch, acknowledged.lsn
    committed, receipt = acknowledged.committed, acknowledged.receipt

    def check():
        current = {row: backend.lookup(row, mounting=True) for row in workload.rows}
        assert current[acknowledged.rewritten_key] == acknowledged.rewritten
        rows = {row: value for row, (value, _) in current.items()}
        later = backend.lookup("later")
        assert later == committed
        workload.assert_rows({**rows, "later": later[0]}, include_later=True)
        replay = backend.batch(batch, key=key)
        assert replay.status_code == 201, replay.text
        assert replay.json() == receipt
        assert backend.lookup("later") == committed
        assert backend.lookup(acknowledged.rewritten_key) == acknowledged.rewritten

    # Recover the acknowledged receipt on the rewrapped original primary first.
    check()
    assert ha._primary_lsn(cluster) == lsn
    # The token survived replay, cold open and the metadata rewrap. It
    # must still be usable immediately before we fence this exact owner.
    _, control = acknowledged.retained_page.assert_current(backend, workload)
    retained = acknowledged.retained_page.resume(backend)
    evidence.record_reader("reader_rewrap", lsn=lsn, **retained, **control)
    backend.restart()
    check()
    denied = acknowledged.retained_page.assert_fenced(backend, workload)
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
        volume_offline=offline,
    )
    check()
    # A cold promoted writer must not adopt the previous owner's page
    # when it recovers the table and the original acknowledgement.
    cold = acknowledged.retained_page.assert_promoted_unavailable(backend, workload)
    evidence.record_reader(
        "reader_fencing",
        switch_lsn=lsn + 1,
        fence_sha256=ha._canonical_json_sha256(fence),
        **denied,
        **{f"cold_{name}": value for name, value in cold.items()},
    )
    from standby_migration import _assert_index

    promoted = replace(workload, rows=workload.rows | {"later": workload.later})
    matched = []
    index = _assert_index(
        cluster.standby,
        promoted,
        hot_standby=True,
        matched=matched,
        absent=(acknowledged.retired_body,),
    )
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
        index_name=index,
        indexed_rows=len(matched),
        retired_body_absent=True,
    )


def _retained(cluster, seed, stores, ring, successors, live, evidence):
    """Both live KEKs changed. Immutable archives must still prevent retirement."""
    pins, generation, binding, retained, digest = seed
    # Both private WAL copies must agree with the observed, non-forced
    # promotion. A fresh worker restores the independently published seed.
    assert cluster.primary.proc is None and cluster.standby.proc is None
    with TemporaryDirectory(dir=cluster.root) as work:
        home = Path(work).resolve(strict=True)
        scratch = home / "scratch"
        scratch.mkdir(mode=0o700)
        binary = Path(cluster.primary.binary).resolve(strict=True)
        plan = dict(
            version=1,
            operation_id=secrets.token_hex(16),
            backend="hot_standby",
            operation="recover",
            limits=dict(
                max_rows=1, concurrency=1, max_bytes=8 << 30, memory_bytes=128 << 20
            ),
            spec=dict(
                **pins,
                antfly=str(binary),
                antfly_sha256=file_sha256(binary).hex(),
                generation=generation,
                identity=cluster.seed_identity(),
                binding=binding,
                checkpoint_lsn=evidence.observations["seed"]["checkpoint_lsn"],
                acknowledged_lsn=evidence.observations["acknowledgement"]["lsn"],
                fence_sha256=evidence.observations["fencing"]["fence_sha256"],
                old_primary_id=cluster.primary.node_id,
                slot_name=cluster.standby.slot_name,
                former_fence=str(
                    (cluster.primary.ha_root / "fence.wal").resolve(strict=True)
                ),
                promoted_fence=str(
                    (cluster.standby.ha_root / "fence.wal").resolve(strict=True)
                ),
                metadata_sha256=digest,
                metadata_keyring=str(ring.resolve(strict=True)),
                retained=str(retained.resolve(strict=True)),
                object_store=str((cluster.root / "object-store").resolve(strict=True)),
                scratch=str(scratch),
            ),
        )
        turn = _controller(home, plan)
        prepared = turn("advance", "--max-turns", "2")
        assert prepared["phase"] == "execute"
        paused = turn("pause", "--if-match", prepared["checkpoint_sha256"])
        assert paused["paused"]
        resumed = turn("resume", "--if-match", paused["checkpoint_sha256"])
        done = turn(
            "advance", "--max-turns", "4", "--if-match", resumed["checkpoint_sha256"]
        )
        assert done["phase"] == "complete" and done == turn("status")
        verified = done["evidence"]["verify"]
        assert verified["metadata_sha256"] == digest
        assert verified["key_dependency"]["key_reference"] == "metadata"
        assert (
            verified["fence_sha256"] == evidence.observations["fencing"]["fence_sha256"]
        )
        assert done["evidence"]["retire"] == dict(
            copies=2, retained=True, key_retirement_authorized=False
        )
        assert not list(scratch.iterdir())
    envelope_pin = standby_metadata_register(cluster.root, stores)
    refs = audit_standby_metadata_retirement(
        cluster.primary.binary,
        cluster.root,
        retained,
        stores,
        ring,
        successors,
        generation=generation,
        envelope_pin=envelope_pin,
    )
    assert len(refs["metadata"]) == 2
    # The same complete inventory that refused to retire the seed key must
    # clear the former live-only primary key, with no access to that key.
    manifest = cluster.root / "standby-retirement.json"
    standby_scope = evidence.observations["independent_keys"]["standby_scope_id"]
    audited, cleared = _audit_live_key(
        cluster.primary.binary,
        stores,
        ring,
        manifest,
        live,
        refs,
        envelope_pin=envelope_pin,
        profiles=ring.parent / "metadata-profiles.json",
        retained_roots=standby_seed_roots(retained, stores[1], generation),
        standby_scope=standby_scope,
        recovered=verified,
    )
    evidence.record(
        "archives", generation=generation, sha256=digest, copies=len(refs["metadata"])
    )
    assert audited == sum(map(len, refs.values()))
    evidence.record("retained", dependencies=audited, key_reference="metadata")
    evidence.record(
        "retirement",
        status="retirement_dependency",
        live_key_reference=live["wrapping_key_id"],
        live_key_status=cleared,
        live_stores_rewrapped=len(stores),
        retained_seeds=len(refs["metadata"]),
        omitted_seeds_rejected=True,
    )
    evidence.record(
        "post_recovery",
        scope="standby_metadata",
        key_reference=live["wrapping_key_id"],
        status=cleared,
        key_retirement_authorized=False,
        primary_scope_id=live["store_id"],
        standby_scope_id=standby_scope,
        verified_copies=audited,
        inventory_sha256=file_sha256(manifest).hex(),
        archive_sha256=verified["metadata_sha256"],
        topology_sha256=verified["topology_sha256"],
        checkpoint_sha256=verified["checkpoint_sha256"],
        fence_sha256=verified["fence_sha256"],
        durable_lsn=evidence.observations["restart"]["durable_lsn"],
    )


def qualify_standby(cluster, ring, monkeypatch, workload, evidence, offline):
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
    # The key used to acknowledge the write can clear after recovery while
    # the immutable seeds still require their original wrapping key.
    replay_ring = ha._auth_ring(cluster.root, _LIVE_PRIMARY)
    lsn = ha._primary_lsn(cluster)
    with _rotate(
        cluster,
        standby,
        installed,
        enrolled[installed],
        ring,
        *successors[installed],
        first,
        lsn,
    ):
        _standby_rows(cluster, workload)
    with _rotate(
        cluster,
        primary,
        source,
        enrolled[source],
        ring,
        _LIVE_PRIMARY,
        replay_ring,
        second,
        lsn,
    ):
        _standby_rows(cluster, workload)
    live = _ROTATION.verify(
        primary.binary, source, _OWNER, replay_ring, (_LIVE_PRIMARY,)
    )
    assert live["store_id"] == enrolled[source]["store_id"]
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        url = primary.url + ha.DB_API_ROOT
        group = replication._public_group(session, url, workload.table)
        assert group == primary.shard_id
        backend = replication.ReplicationBackend(
            "hot_standby", cluster, session, url, workload.table, group
        )
        workload, acknowledged = _replay(backend, workload, monkeypatch, evidence)
        with _rotate(
            cluster,
            primary,
            source,
            live,
            replay_ring,
            *successors[source],
            second,
            acknowledged.lsn,
        ) as blocked:
            # The envelope, WAL policy and current index each depend on this key.
            assert blocked is not None and blocked >= 3
            _standby_rows(cluster, workload, include_later=True)
            assert backend.lookup("later", mounting=True) == acknowledged.committed
            retry = backend.batch(acknowledged.batch, key=acknowledged.key)
            assert retry.status_code == 201 and retry.json() == acknowledged.receipt
            assert backend.lookup("later") == acknowledged.committed
            assert ha._primary_lsn(cluster) == acknowledged.lsn
        _ROTATION.verified_successor(
            primary.binary,
            source,
            _OWNER,
            replay_ring,
            first,
            {"id": _LIVE_PRIMARY},
            {"id": successors[source][0]},
            live,
        )
        evidence.record(
            "independent_keys",
            primary_scope_id=enrolled[source]["store_id"],
            standby_scope_id=enrolled[installed]["store_id"],
            wrong_keys_rejected=True,
        )
        evidence.record(
            "rewrap",
            scope="standby_metadata",
            stores=len(enrolled),
            predecessor="metadata",
            primary_successor="metadata-primary",
            standby_successor="metadata-standby",
        )
        _promote(backend, workload, acknowledged, first, monkeypatch, evidence, offline)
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
    _retained(cluster, seed, list(enrolled), ring, successors, live, evidence)
